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

import asyncio
import base64
import binascii
import contextvars
import functools
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from functools import partial
from http import HTTPStatus
from pathlib import Path
from typing import Any, TypeVar

import jsonschema
import yaml
from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.http11 import Request, Response

from artalized_pipeline.agent_skill import (
    CatalogFacts,
    catalog_from_pipelines,
    pack_launch_metadata_problems,
    pipeline_reference,
    read_catalog_facts,
    read_launch_metadata,
    render_skill,
    render_supervision_skill,
    skill_path,
    supervision_skill_path,
    write_skill,
    write_supervision_skill,
)
from artalized_pipeline.binding import MOCK_WORKFLOW_PACK as _MOCK_WORKFLOW_PACK
from artalized_pipeline.binding import BindingValidationError as _BindingValidationError
from artalized_pipeline.binding import list_binding_profiles as _list_binding_profiles
from artalized_pipeline.binding import load_binding as _load_binding
from artalized_pipeline.binding import resolve_contract_reference as _resolve_contract_reference
from artalized_pipeline.concurrency_key import (
    CONCURRENCY_KEY_HELD_CODE,
    ConcurrencyKeyEmpty,
    ConcurrencyKeyHeld,
    ConcurrencyKeyRefusal,
)
from artalized_pipeline.config_root import (
    bind_config_root,
    config_root,
    default_config_root,
    is_external,
    unbind_config_root,
    validate_config_root,
)
from artalized_pipeline.contract import ContractValidationError as _ContractValidationError
from artalized_pipeline.contract import node_artifact as _node_artifact
from artalized_pipeline.contract import parse_node_reference as _parse_node_reference
from artalized_pipeline.engine import PipelineStartupError as _PipelineStartupError
from artalized_pipeline.engine import _validate_base_session as _engine_validate_base_session
from artalized_pipeline.engine import _validate_session_bases as _engine_validate_session_bases
from artalized_pipeline.engine import (
    _validate_session_input_references as _engine_validate_session_input_references,
)
from artalized_pipeline.engine import load_pipeline_config as _load_pipeline_config
from artalized_pipeline.entry_plan import PIPELINE_PROBE_SCOPE, STATE_PROBE_TIMEOUT_SECONDS
from artalized_pipeline.entry_plan_adapter import BuiltEntryPlan
from artalized_pipeline.generated_pack_refusal import generated_pack_refusal
from artalized_pipeline.generated_packs import GenerationError
from artalized_pipeline.git_exclude import (
    GitExcludeError,
    IgnoreMode,
    ensure_path_excluded,
    parse_ignore_mode,
    validate_ignore_mode_for_root,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.mock_workflow_walk import run_tree_reaches_mock_workflows
from artalized_pipeline.output_schema import (
    OutputSchemaError as _OutputSchemaError,
)
from artalized_pipeline.output_schema import (
    OutputValidationError as _OutputValidationError,
)
from artalized_pipeline.output_schema import parse_decision_form as _parse_decision_form
from artalized_pipeline.output_schema import parse_output_schema as _parse_output_schema
from artalized_pipeline.output_schema import validate_decision_form as _validate_decision_form
from artalized_pipeline.output_schema import validate_form_edit as _validate_form_edit
from artalized_pipeline.output_schema import validate_outputs as _validate_outputs
from artalized_pipeline.pack_permissions import (
    MissingPackPermissions,
    missing_permissions_for_run,
)
from artalized_pipeline.pipeline_header import pipeline_section
from artalized_pipeline.run_continuation import FAN_OUT_DEFINITION_HASH_KEY
from artalized_pipeline.watchdog_status import watchdog_not_attempted
from artalized_pipeline.worktree_lock import WorktreeLockStore

from .access import AccessLevel, AccessValueError, parse_access
from .accounts import (
    CLOSE_ACCOUNT_REMOVED,
    CLOSE_ACCOUNT_SIGNED_OUT,
    AccountAccess,
    AccountConnection,
    list_accounts,
    normalized_email,
)
from .addons import (
    AddonNamespaceState,
    AuthorizationDecision,
    addon_namespace_state,
    evaluate_addon_request_scopes,
    holds_read_grant,
)
from .audit_patch import AuditPatchPlanError
from .audit_patch_service import AuditPatchApprovalError, AuditPatchService
from .auth import (
    AllowedAccountsFilter,
    DevIdentityVerifier,
    Session,
    SessionStore,
    TokenVerificationError,
    TokenVerificationUnreachableError,
    TokenVerifier,
    VerifiedIdentity,
)
from .auth_mode import DEFAULT_AUTH_MODE, AuthMode
from .batch_poller import BatchJobPoller, cancel_open_batch_jobs
from .binding_profile import read_declared_binding_profile, resolve_binding_profile
from .capabilities import (
    ACCOUNT_VERBS_WITHOUT_PROJECT,
    GLOBAL_SCOPE,
    NO_PACK,
    OWNER_ONLY_VERBS,
    OWNER_WRITE_VERBS,
    UNSCOPED_VERBS,
    Capability,
    CapabilityValueError,
    PackSandboxCapability,
    PackSandboxCapabilityValueError,
    PackSource,
    ScopeSource,
    pack_source,
    parse_capability,
    parse_pack_sandbox_capability,
    scope_sources,
)
from .capability_client import (
    DEFAULT_HANDLER_TIMEOUT_SECONDS,
    WATCH_HANDLER_TIMEOUT_SECONDS,
    CapabilityInvocationFailure,
    invoke_pack_capability,
)
from .capability_watch import watch_fingerprint
from .capped_pack_run import PackRunUnavailableError
from .config_root import (
    LOGICAL_CONFIG_PREFIX,
    engine_config_root_args,
    is_within_workspace_or_config_root,
    logical_config_remainder,
    resolve_logical_config_path,
)
from .connection_trust import is_addressed_locally, is_operator_process, origin_is_allowed
from .contracts import list_workspace_contracts
from .deep_audit import DeepAuditPlanError
from .deep_audit_service import DeepAuditApprovalError, DeepAuditService
from .entry_plan import (
    EntryPlanDerivationFailure,
    declares_state_probe,
    derive_for_continue,
    derive_for_start,
    entry_plan_answer_fields,
    parse_entry_plan,
    refusal_frame,
)
from .fan_out_branches import project_fan_out_branches
from .generated_pack_status import generated_pack_names, generated_pack_statuses
from .hitl_scan import (
    HitlScanError,
    InputDescriptor,
    derive_pipeline_traits,
    scan_pipeline_context,
    scan_pipeline_inputs,
    scan_pipeline_yaml,
)
from .home_project import refused_workspace_reason
from .invocation_context import (
    InvocationContext,
    InvocationContextError,
    lock_key_for,
    pipeline_takes_worktree_lock,
    resolve_invocation_context,
)
from .lines_of_work import compute_lines_of_work
from .manifest import (
    INVALID_MANIFEST,
    ManifestValidationError,
    PackDependency,
    parse_manifest,
)
from .node_history import NodeHistoryQueryError
from .overlay_markers import editor_node_overlays
from .owner import is_loopback_host, is_owner_caller
from .pack_capabilities import (
    CapabilityDeclarationError,
    CapabilityKind,
    PackCapability,
    find_pack_capability,
    load_pack_capabilities,
)
from .pack_dependencies import build_pack_dependency_report
from .pack_dependencies_file import (
    PackDependencyDeclarationError,
    add_required_pack_entry,
    remove_required_pack_entry,
)
from .pack_key_scope import listing_resolution_scope, run_start_resolution_scope
from .pack_permission_state import pack_permission_state
from .pack_pipelines import (
    CONFIG_SOURCES_ERROR_PIPELINE,
    GENERATION_ERROR_PIPELINE,
    PackPipelineError,
    count_shipped_pipelines,
    list_pack_pipeline_configs,
    list_pack_pipeline_configs_with_error,
    pack_config_sources_problem,
    pack_pipeline_config_prefix,
)
from .pack_readiness import pipeline_readiness
from .pack_registration import (
    PackRegistration,
    PackRegistrationLog,
    PackRegistrationRefusal,
    move_checkout,
    pin_to_checkout_head,
    refuse_dirty_checkout,
    refuse_unexpected_commit,
)
from .pack_resolution import (
    RECORDED_PACK_ERRORS,
    PackResolutionError,
    authored_pack_root,
    is_first_party_pack,
    list_authored_pack_names,
    list_workspace_artifacts,
    pack_of_pipeline_path,
    pack_provenance,
    pack_roots,
    pipeline_yaml_path,
    platform_pack_source,
    recorded_generated_pack_scope,
    referenced_pack_checkout,
    referenced_packs,
    remembered_pack_roots_scope,
    resolve_pack_address,
    resolve_pack_directory,
    resolve_pack_file,
    resolve_pack_root,
    resolve_pipeline_reference,
    split_pack_address,
    validate_personal_packs,
    waiting_build_message,
)
from .packs import (
    list_available_packs,
    list_resolvable_pack_names,
    list_resolvable_packs,
    list_usable_personal_pack_names,
)
from .projects import (
    HomeProjectImmutableError,
    ProjectCollisionError,
    ProjectNotFoundError,
    ProjectRegistry,
    derive_status,
)
from .public_api import (
    PUBLIC_API_MAJOR,
    PUBLIC_API_VERSION,
    ConnectionAuthMode,
    discovery_document,
)
from .publisher_signing import (
    PublisherVerificationError,
    TrustPolicyError,
    addon_statement,
    load_trust_policy,
    verify,
)
from .registration_gate import is_registration_permitted
from .registration_policy import DEFAULT_REGISTRATION_POLICY, RegistrationPolicy
from .registry import PipelineNotFoundError, PipelineRegistry
from .replay import ReplayLaunchError
from .run_audit import AuditorUnavailableError
from .run_continue import (
    compare_settings,
    compute_reuse_plan,
    describe_differences,
    workspace_differences,
)
from .run_fix_helper import RunFixHelper, RunFixRefusal
from .run_monitor import (
    NodeRunPipelineContext,
    RunMonitorStore,
    ScopeNotFoundError,
    belongs_to_run_scope,
    build_sub_dags,
    cache_lapse_from_ledger_rows,
    called_pipeline_reference,
    canonicalize_timestamp,
    canonicalize_timestamp_text,
    compute_elapsed_seconds,
    declares_concurrency_key,
    invocation_summary,
    parse_pipeline_dag,
    prefab_types_for,
    read_pipeline_groups,
    read_watchdog_repair_reference,
    recovery_passed_unobserved,
    usage_object_from_node_run_state,
)
from .run_start_gate import UpgradeInProgressError
from .run_summary import SUMMARY_VIEW
from .runner import PipelineRunner
from .schedule_declaration import read_schedule_cron
from .script_read import ScriptRefusal, resolve_script_file
from .server_updates import ServerUpdates
from .server_upgrade import UpgradeRequest, upgrade_error
from .state import (
    AddonGrantRow,
    AddonIdentityRow,
    AuditEvent,
    ChatMessage,
    HitLItem,
    HitLStatus,
    NodeMessage,
    PipelineRecord,
    Project,
    ThreadType,
    utcnow,
)
from .store import SQLiteStateStore
from .tunnel import TunnelState
from .workspace_config import ConfigState, inspect_artalized_config
from .workspace_deployer import DeployerError, WorkspaceDeployer

_RUN_STATE_POLL_INTERVAL = 1.0  # seconds
# REQ-UI-114: how recently a node run must have ended for the poll loop to
# announce the `recovering` state it passed through between two polls. Bounds
# the announcement to live transitions, so a subscriber attaching to an old run
# is not shown a recovery that finished long ago.
_RECOVERY_REPLAY_WINDOW_SECONDS = 5 * _RUN_STATE_POLL_INTERVAL
_PACK_WATCH_POLL_INTERVAL = 1.0  # seconds
# Workers of the dedicated executor every piece of pack-provided blocking work
# runs on -- handler subprocesses for both `pack.query` and the watch poller, and
# the pack-declared filesystem walks that decide whether a watch fired. Pack code
# is untrusted and free to hang for its whole budget, so it is kept off the
# default executor entirely: the run-state poll loop and every store read reach
# their threads through that shared pool, and must be able to obtain one no
# matter how much pack code is in flight.
_MAX_CONCURRENT_PACK_BLOCKING_CALLS = 8
# Result of one blocking pack call, so the executor helper is transparent to the
# type of whatever it is handed to run.
_PackResultT = TypeVar("_PackResultT")
# Subscriptions the pack-capability poller serves at once. Below the executor's
# width on purpose: the watch path cannot claim every pack worker, so an
# interactive `pack.query` still finds capacity however many subscriptions are
# being served. The ceiling covers a *whole* serve rather than its handler
# invocation alone -- the declaration load and the fingerprint walk are
# pack-provided blocking work on the same executor, and bounding only the
# invocation left the reserve this gap is meant to create purely nominal.
_MAX_CONCURRENT_PACK_WATCH_SERVES = 4
# Consecutive failed invocations one subscription may retry before its baseline
# is left advanced. The rollback exists for a transient failure, but a handler
# that fails deterministically would otherwise re-detect the same change and
# re-invoke every poll cycle forever, holding a watch slot and a pack worker
# indefinitely. After this many attempts the change is abandoned and the
# subscribers are told, so a broken capability settles instead of spinning.
_MAX_CONSECUTIVE_WATCH_FAILURES = 3
_HITL_CHUNK_SIZE = 1024

# Wire version of the generic pack-capability verb family. It is a property of
# the verbs, not of any pack: the primitive's request/response and push shapes
# evolve together, so one number lets an add-on negotiate the whole family. It
# is advertised by `server.info` (so an add-on can check before its first call),
# echoed on every reply, and refused when a request names a version this server
# does not implement. Bump it only for a breaking change to those shapes.
PACK_CAPABILITY_API_VERSION = 1

# Returned when a pack-dependency check could not be produced at all. It is a
# distinct code rather than an absent report: a null report is the published way
# of saying the manifest declared no `pack_dependencies`, and a check that never
# ran must not be readable as one that found nothing to do.
PACK_DEPENDENCY_REPORT_FAILED = "pack_dependency_report_failed"

# Run statuses that end a run. A cancel targeting an already-terminal run is a
# no-op success (the natural completion or a duplicate signal won).
_TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "incomplete"})

# Full set of valid run statuses (the RunStatus enum in
# pipeline/artalized_pipeline/identity.py). Used to reject a malformed `status`
# filter on runs.list with a structured error (AC-005).
_VALID_RUN_STATUSES = frozenset(
    {
        "pending",
        "running",
        "paused",
        "waiting",
        "completed",
        "failed",
        "cancelled",
        "incomplete",
    }
)

_logger = logging.getLogger(__name__)

_ANONYMOUS_USER_SUB = "anonymous"
_LOCAL_OWNER_USER_SUB = "local-owner"
# Enough to catch a slip; Google decides which addresses exist.
_EMAIL_ADDRESS = re.compile(r"[^@\s]+@[^@\s]+")
_UNKNOWN_SESSION_ERROR = {"type": "auth_error", "error": "Unknown or expired session"}

_INVALID_ADDON_CREDENTIAL_ERROR = {
    "type": "auth_error",
    "code": "invalid_addon_credential",
    "error": (
        "unknown or revoked add-on credential; an operator must "
        "re-register the add-on to issue a new one"
    ),
}


def _account_not_authorised_error(email: str | None, *, is_requested: bool = False) -> dict:
    """The refusal of an account that may not use this server, naming the account it is about.

    *is_requested* tells the person that the owner sees their request.
    """
    account = {"email": email} if email else {}
    return {
        "type": "auth_error",
        "code": "account_not_authorised",
        "error": "account not authorised",
        **account,
        "is_requested": is_requested,
    }


def _named_session_token(msg: dict) -> str | None:
    """The `session_token` a message names, or ``None`` when it names none."""
    token = msg.get("session_token")
    return token if isinstance(token, str) and token else None


def _is_valid_status_list(statuses: object) -> bool:
    """Return whether *statuses* is a non-empty list of valid run statuses."""
    return (
        isinstance(statuses, list)
        and len(statuses) > 0
        and all(isinstance(entry, str) and entry in _VALID_RUN_STATUSES for entry in statuses)
    )


def _batch_submitted_at_member(entry: dict) -> dict:
    """The `batch_submitted_at` frame member of a node parked on a batch job (REQ-PIPELINE-131)."""
    submitted_at = entry.get("batch_submitted_at")
    return {"batch_submitted_at": submitted_at} if submitted_at else {}


class PipelineValidationError(Exception):
    """Raised when a pipeline YAML fails the validation registration applies.

    Carries the offending payload field when the underlying scan identified one,
    so the `register_pipeline` verb can keep reporting `field` unchanged while
    the pack-install path reports the same failure per pipeline instead.
    """

    def __init__(self, message: str, *, field: str | None = None) -> None:
        super().__init__(message)
        self.field = field


def _run_level_control_error(msg: dict) -> str | None:
    """Validate the optional run-level controls of a trigger request.

    REQ-CLI-028 AC-002: ``max_retries`` (a whole number, 0 or more) and
    ``timeout_seconds`` (a whole number, 1 or more) override the pipeline-level
    retry limit and set a compute limit for this run only.
    Returns a human-readable error naming the offending field, or ``None`` when
    both are absent or valid. A boolean is refused explicitly because it is an
    ``int`` subtype in Python and would otherwise read as 0 or 1.
    """
    limits = {"max_retries": 0, "timeout_seconds": 1}
    for field, minimum in limits.items():
        value = msg.get(field)
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int):
            return f"{field} must be a whole number"
        if value < minimum:
            return f"{field} must be {minimum} or more"
    return None


def _runs_continue_input_error(msg: dict) -> dict | None:
    """Return the `field` and `message` of the first malformed `runs.continue` option, or `None`."""
    rerun = msg.get("rerun")
    if rerun is not None and (
        not isinstance(rerun, list) or not all(isinstance(node, str) and node for node in rerun)
    ):
        return {"field": "rerun", "message": "rerun must be a list of node ids"}
    for field in ("dry_run", "accept_workspace_changes", "from_state"):
        if not isinstance(msg.get(field, False), bool):
            return {"field": field, "message": f"{field} must be a boolean"}
    if msg.get("entry_plan") is not None:
        try:
            parse_entry_plan(msg["entry_plan"])
        except (ValueError, KeyError, TypeError) as error:
            return {"field": "entry_plan", "message": f"entry_plan is not valid: {error}"}
    return None


def _entry_plan_option_error(msg: dict, *, allow_dry_run: bool) -> dict | None:
    """Return the `field` and `message` of the first malformed entry-plan option, or `None`."""
    for field in ("dry_run", "fresh"):
        if not isinstance(msg.get(field, False), bool):
            return {"field": field, "message": f"{field} must be a boolean"}
    if msg.get("dry_run") and not allow_dry_run:
        return {"field": "dry_run", "message": "dry_run applies to runs.enter only"}
    if msg.get("entry_plan") is not None:
        try:
            parse_entry_plan(msg["entry_plan"])
        except (ValueError, KeyError, TypeError) as error:
            return {"field": "entry_plan", "message": f"entry_plan is not valid: {error}"}
    return None


def _run_level_control_kwargs(msg: dict) -> dict:
    """The validated run-level controls present on a trigger, as runner keywords."""
    return {
        field: msg[field]
        for field in ("max_retries", "timeout_seconds")
        if msg.get(field) is not None
    }


def _validate_trigger_inputs(inputs: dict, schema: list[InputDescriptor]) -> str | None:
    """Validate trigger-time inputs against the declared pipeline schema.

    Returns a human-readable error string on failure, ``None`` on success.
    Checks: presence of required keys (``InputDescriptor.required``: an
    ``external``, non-dynamic input with no declared default), type coercion for
    ``number``/``boolean`` types, and choice membership for ``choice`` types.

    A ``hitl``-sourced input is never required: a value supplied at launch only
    pre-fills its gate, and leaving it out lets the gate ask at run time -- which
    is why the launcher offers to skip it.
    """
    for descriptor in schema:
        value = inputs.get(descriptor.input_id)
        if value is None:
            if descriptor.required:
                return f"Missing required input: '{descriptor.input_id}'"
            continue
        if descriptor.type == "number":
            try:
                float(value)
            except (TypeError, ValueError):
                return f"Input '{descriptor.input_id}': expected a number, got {value!r}"
        elif descriptor.type == "boolean":
            if not isinstance(value, bool) and str(value).lower() not in (
                "true",
                "false",
                "1",
                "0",
            ):
                return f"Input '{descriptor.input_id}': expected a boolean, got {value!r}"
        elif descriptor.type == "choice" and descriptor.choices:
            if str(value) not in descriptor.choices:
                return (
                    f"Input '{descriptor.input_id}': {value!r} is not a valid choice; "
                    f"expected one of {descriptor.choices}"
                )
    return None


def _list_local_branches(workspace_path: str) -> list[str]:
    """Return the local git branch names in ``workspace_path``, sorted.

    Returns an empty list when the path is not a git repository or git fails
    for any reason — the launcher then degrades to a free-text branch field
    rather than surfacing an error.
    """
    try:
        result = subprocess.run(
            ["git", "branch", "--format=%(refname:short)"],
            cwd=workspace_path,
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if result.returncode != 0:
        return []
    branches = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    return sorted(branches)


_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_PORT = 8765

_HEALTH_BODY = b"OK"
# ``*`` without credentials: /health is the one path besides the discovery document that
# any website may read. It is unauthenticated and discloses only ``OK``,
# and the web client's origin varies by host, so an allowlist would add
# configuration for no security gain (REQ-BUG-022 D-1).
_HEALTH_HEADERS = Headers(
    [
        ("Content-Type", "text/plain"),
        ("Content-Length", str(len(_HEALTH_BODY))),
        ("Access-Control-Allow-Origin", "*"),
    ]
)

_HEALTH_PREFLIGHT_REQUEST_LINE = re.compile(rb"^OPTIONS /health(\?[^ \r\n]*)? HTTP/1\.[01]\r\n")
_HEALTH_PREFLIGHT_MAX_REQUEST_LINE = 512
_HEALTH_PREFLIGHT_REPLY = (
    b"HTTP/1.1 204 No Content\r\n"
    b"Access-Control-Allow-Origin: *\r\n"
    b"Access-Control-Allow-Methods: GET\r\n"
    b"Access-Control-Allow-Headers: Authorization\r\n"
    b"Access-Control-Max-Age: 600\r\n"
    b"Content-Length: 0\r\n"
    b"Connection: close\r\n"
    b"\r\n"
)


class _HealthPreflightConnection(ServerConnection):
    """Answer ``OPTIONS /health`` before the WebSocket handshake parser sees it.

    ``websockets`` rejects every non-GET request line inside its request parser
    and closes the connection with no HTTP reply, so ``process_request`` never
    runs for a CORS preflight. A browser that sends ``Authorization`` on the
    health probe issues that preflight first, so it is answered here, from the
    first bytes of the connection, for ``/health`` only (REQ-BUG-022 D-3).
    Everything else is delegated to the stock connection.
    """

    _first_chunk_seen = False

    def data_received(self, data: bytes) -> None:
        is_first_chunk = not self._first_chunk_seen
        self._first_chunk_seen = True
        if is_first_chunk and self._is_health_preflight(data):
            self.transport.write(_HEALTH_PREFLIGHT_REPLY)
            self.transport.close()
        else:
            super().data_received(data)

    @staticmethod
    def _is_health_preflight(data: bytes) -> bool:
        request_line_end = data.find(b"\r\n", 0, _HEALTH_PREFLIGHT_MAX_REQUEST_LINE)
        return (
            request_line_end != -1
            and _HEALTH_PREFLIGHT_REQUEST_LINE.match(data[: request_line_end + 2]) is not None
        )


def _read_pipeline_yaml_id(yaml_path: Path) -> str | None:
    """Return the ``pipeline.id`` field from a pipeline YAML, or None on failure.

    Used by ``pipeline.bindings.list`` (REQ-PIPELINE-039) to translate the
    server registry's UUID-typed ``pipeline_id`` to the author-chosen id used
    in binding file names.
    """
    try:
        with yaml_path.open() as f:
            raw = yaml.safe_load(f)
    except (OSError, yaml.YAMLError):
        return None
    if not isinstance(raw, dict):
        return None
    body = raw.get("pipeline")
    if not isinstance(body, dict):
        return None
    declared = body.get("id")
    if isinstance(declared, str) and declared.strip():
        return declared.strip()
    return None


def _scan_binding_profiles(
    workspace_root: Path, pipeline_id: str, own_pack: str | None
) -> list[str]:
    """Return every binding profile available for ``pipeline_id`` in *workspace_root*.

    Mirrors :func:`artalized_pipeline.binding.list_binding_profiles`; duplicated here
    to avoid a cross-package import — the server and pipeline engine are independent
    packages that integrate only through the CLI/subprocess contract, not by importing
    each other's code. REQ-PIPELINE-039 OQ-003.

    Both binding layers are scanned (REQ-PLATFORM-046): the flat
    `.artalized/bindings/` workspace override, and ``own_pack``'s own
    `bindings/` directory when the pipeline resolves into one. Offering the
    user a profile list the engine would not accept -- or withholding one it
    would -- is the divergence a hand-kept mirror exists to prevent, so the
    enumeration goes through the same layered rule the engine's copy uses.
    """
    prefix = f"{pipeline_id}."
    suffix = ".binding.yaml"
    profiles: set[str] = set()
    names = list(list_workspace_artifacts(workspace_root, "bindings"))
    if own_pack is not None:
        pack_dir = resolve_pack_directory(workspace_root, own_pack, "bindings")
        if pack_dir is not None:
            names.extend(entry.name for entry in pack_dir.iterdir() if entry.is_file())
    for name in names:
        if not name.startswith(prefix) or not name.endswith(suffix):
            continue
        profile = name[len(prefix) : -len(suffix)]
        if profile:
            profiles.add(profile)
    return sorted(profiles)


@dataclass(frozen=True)
class _ProbeConsultation:
    """What consulting the state probe before a trigger decided.

    `derived` is the plan the probe produced, `None` when it was not consulted or when the
    answer already sent was a refusal; `answered` is true when the caller has been answered
    (a refusal or `work_exists`) and the start stops.
    """

    derived: BuiltEntryPlan | None = None
    answered: bool = False


def _concurrency_key_held_frame(concurrency_key: str, holding_run_id: str) -> dict:
    """The one error body of a start request refused for a held key (REQ-PIPELINE-140)."""
    return {
        "type": "error",
        "code": CONCURRENCY_KEY_HELD_CODE,
        "message": str(ConcurrencyKeyHeld(concurrency_key, holding_run_id)),
        "concurrency_key": concurrency_key,
        "holding_run_id": holding_run_id,
    }


@dataclass(frozen=True)
class _StartRequest:
    """A validated run start of `trigger_pipeline` or `runs.enter`, before any run row exists."""

    record: PipelineRecord
    merged_inputs: dict
    invocation_context_json: str | None
    active_profile: str | None
    resolved_profile: str
    run_level_controls: dict
    non_interactive: bool


@dataclass(frozen=True)
class _Registrant:
    """The identity a pipeline registration is stamped with, and its policy verdict.

    Resolved once per request by every path that creates pipeline records, so the
    identity persisted on the record is exactly the one the registration policy
    judged. `Server._revalidate_registrations` replays that decision at the next
    startup, so a path that registered without consulting the gate would
    quarantine its own records on the next restart.
    """

    subject: str | None
    email: str | None
    via_localhost: bool
    is_permitted: bool


# The identity of a registration the server makes on its own, with no external
# caller: no subject and no locality, which `Server._revalidate_registrations`
# treats as owner trust and never quarantines.
_SERVER_REGISTRANT = _Registrant(subject=None, email=None, via_localhost=False, is_permitted=True)


def _canonical_registration(
    records: list[PipelineRecord],
) -> PipelineRecord | None:
    """Pick the registration that owns a config's identity, oldest first.

    *records* are the rows registered against one config path, newest first (the
    order the registry query returns). The oldest live row is the identity every
    earlier consumer already points at -- its run history, schedule and DAG
    snapshot -- so it is the one reconciliation preserves. When every row is
    retired the oldest of those is returned instead, letting a config the pack
    ships again reclaim its original id rather than minting a new one.
    """
    if not records:
        return None
    live = [record for record in records if not record.retired]
    return (live or records)[-1]


def _pack_registration_state(pipelines_shipped: int, pipelines_registered: int) -> str:
    """Derive a pack's `state` from its shipped and registered pipeline counts.

    "unregistered" iff the pack ships at least one pipeline and none of them
    are registered. A pack shipping zero pipelines (contract- or node-only)
    contributes usable material regardless, so it stays "installed" rather
    than being reported as broken.
    """
    if pipelines_shipped > 0 and pipelines_registered == 0:
        return "unregistered"
    return "installed"


class _PathOutsideWorkspaceError(Exception):
    """Raised when a caller-supplied path resolves outside its workspace root."""


def _containment_root(workspace_root: Path, relative: str) -> Path:
    """Return the directory *relative* must stay inside.

    A logical `.artalized/` address lives under the config root, so for a
    project with an external root that root is the boundary; every other address,
    and every default-root project, is contained by the workspace.
    """
    if logical_config_remainder(relative) is None:
        return workspace_root
    bound_root = config_root(workspace_root)
    if bound_root == default_config_root(workspace_root):
        return workspace_root
    return bound_root


async def _resolve_within_workspace(workspace_root: Path, relative: str) -> Path:
    """Resolve *relative* under *workspace_root* and assert containment.

    Authorization resolves which workspace a verb may touch; this is what keeps
    the handler inside it. Without the check, a verb authorized on workspace A
    still read and wrote arbitrary files through a ``../`` in a caller-supplied
    path, which made the scope decision advisory.

    A logical `.artalized/<path>` address maps to the workspace's config root
    (`resolve_logical_config_path`, the mapping the read side shares) and is
    contained by that root, so a project that keeps its configuration outside
    the repository reads and writes it there.

    ``Path.__truediv__`` returns *relative* unchanged when it is absolute and
    ``Path.resolve`` follows symlinks, so an absolute path, a traversal and a
    symlink pointing out of the containing root are all refused by the one check.

    Raises ``_PathOutsideWorkspaceError`` when the target escapes the root and
    ``OSError`` when resolution itself fails.
    """
    resolved_root = await asyncio.to_thread(_containment_root(workspace_root, relative).resolve)
    resolved_target = await asyncio.to_thread(
        resolve_logical_config_path(workspace_root, relative).resolve
    )
    try:
        resolved_target.relative_to(resolved_root)
    except ValueError:
        raise _PathOutsideWorkspaceError(str(relative)) from None
    return resolved_target


def _assert_within_workspace_or_config_root(target: Path, workspace_root: Path) -> None:
    """Raise `_PathOutsideWorkspaceError` unless the project owns *target*'s location."""
    if not is_within_workspace_or_config_root(target, workspace_root):
        raise _PathOutsideWorkspaceError(str(target))


def _pipeline_tests_dir(workspace_root: Path, pipeline_config: str) -> Path:
    """Return the tests directory a pipeline's `pipeline_config` implies.

    Test cases live at `<pipeline directory>/<pipeline_name>/tests/`, co-located
    with the pipeline YAML. This is the same directory arithmetic as loading the
    pipeline itself, generalized over both address shapes: a pack address
    resolves through the pack's layers -- authored, fetched, or the platform
    for a first-party pack -- to find the directory the pack's pipeline sits
    in, while a plain workspace-relative path is joined directly.
    """
    split = split_pack_address(pipeline_config)
    if split is None:
        config_path = resolve_logical_config_path(workspace_root, pipeline_config)
        return config_path.parent / config_path.stem / "tests"
    pack_name, relative = split
    relative_path = Path(*relative)
    pack_root = resolve_pack_root(workspace_root, pack_name)
    if pack_root is None:
        # Nothing resolves the pack: keep the same directory shape so a
        # not-found error names a sensible location rather than raising here.
        pack_root = workspace_root
    return pack_root / relative_path.parent / relative_path.stem / "tests"


async def _resolve_removable_pack_dir(workspace_root: Path, pack: str) -> Path | None:
    """Return the on-disk directory `pack.remove` may delete, or None.

    Checks the fetched directory first, then the authored one -- the fetched
    location is fixed and always inside the workspace, so it is resolved
    through the same containment check every other workspace-relative write
    uses. The authored location is configurable and may point outside the
    workspace (the Artalized repository pointing it at its own platform pack
    source, say); a pack resolved from there is refused rather than deleted,
    because `pack.remove` is scoped to this project's own workspace and never
    reaches outside it, configured location or not.

    Returns None when *pack* is not on disk in either directory, or when the
    authored location resolves outside the workspace.
    """
    try:
        fetched_dir = await _resolve_within_workspace(
            workspace_root, f".artalized/packs-fetched/{pack}"
        )
    except _PathOutsideWorkspaceError:
        fetched_dir = None
    if fetched_dir is not None and await asyncio.to_thread(fetched_dir.is_dir):
        return fetched_dir

    authored_dir = authored_pack_root(workspace_root, pack)
    try:
        await asyncio.to_thread(
            _assert_within_workspace_or_config_root, authored_dir, workspace_root
        )
    except (OSError, _PathOutsideWorkspaceError):
        return None
    if await asyncio.to_thread(authored_dir.is_dir):
        return authored_dir
    return None


def _first_party_pack_refusal_message(pipeline_config: str, pack_name: str) -> str:
    """Wording for refusing to write a first-party pack's pipeline.

    Shared by the write-refusal path and the read reply's ``read_only_reason``
    so the two descriptions of the same restriction cannot drift apart.
    """
    return (
        f"Pipeline '{pipeline_config}' belongs to pack "
        f"'{pack_name}', which ships with the platform and is "
        "not editable in this project. Copy the pipeline into "
        ".artalized/pipelines/ and edit that copy instead."
    )


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    """Write *data* to *target* via a same-directory temp file and ``os.replace``."""
    handle, temp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    try:
        with os.fdopen(handle, "wb") as temp_file:
            temp_file.write(data)
        os.replace(temp_name, target)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


class _SkillRefusal(Exception):
    """A skill verb refusal carrying the wire error code and message."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class _ResolvedSkill:
    """A skill's context.md as the engine resolves it, plus its editability."""

    path: Path
    display_path: str
    read_only: bool
    read_only_reason: str | None


def _first_party_skill_refusal_message(skill_ref: str, pack_name: str) -> str:
    """Wording for refusing to write a first-party pack's skill.

    Shared by the read reply's ``read_only_reason`` and the write refusal.
    """
    return (
        f"Skill '{skill_ref}' belongs to pack '{pack_name}', which ships with the "
        "platform and is not editable in this project. Copy the node into "
        ".artalized/nodes/ and edit that copy instead."
    )


def _skill_content_hash(content_bytes: bytes) -> str:
    return "sha256:" + hashlib.sha256(content_bytes).hexdigest()


def _read_pipeline_yaml_body(yaml_path: Path) -> dict:
    """Return the ``pipeline:`` mapping of a pipeline YAML, or ``{}`` on any failure."""
    try:
        with yaml_path.open() as f:
            raw = yaml.safe_load(f)
    except (OSError, yaml.YAMLError):
        return {}
    body = raw.get("pipeline") if isinstance(raw, dict) else None
    return body if isinstance(body, dict) else {}


def _skill_path_segments_are_safe(*parts: str) -> bool:
    """Whether every ``/``-separated segment of *parts* is a plain name.

    A segment that is empty, ``.``, ``..`` or carries a backslash would let a
    reference climb out of the directory it resolves under.
    """
    segments = [segment for part in parts for segment in part.split("/")]
    return all(segment not in {"", ".", ".."} and "\\" not in segment for segment in segments)


_PRODUCTION_BINDING_PROFILE = "default"


def _load_profile_binding(
    workspace_root: Path, pipeline_name: str, pack: str | None, profile: str, not_found: str
):
    """Load *profile*'s binding, or ``None`` when the pipeline ships no profile at all.

    Mirrors the engine: a pipeline shipping no binding resolves implicitly, one
    shipping profiles must ship the requested one.
    """
    available = _list_binding_profiles(workspace_root, pipeline_name, pack)
    if not available:
        return None
    if profile not in available:
        raise _SkillRefusal("not_found", f"{not_found}: the pipeline ships profiles {available}")
    try:
        return _load_binding(workspace_root, pipeline_name, profile, pack)
    except _BindingValidationError as exc:
        raise _SkillRefusal("not_found", f"{not_found}: {exc}") from None


@dataclass(frozen=True)
class _BoundSkill:
    """A contract resolved through a pipeline's binding.

    ``pipeline_label`` is set only for a request that named a node run (``from_node_run``):
    only then does every refusal name the pipeline as well as contract and profile, a
    generated pack's skill open read-only, and a file under the project's config root
    resolve.
    """

    reference: str
    profile: str
    pipeline_label: str | None = None

    @property
    def from_node_run(self) -> bool:
        return self.pipeline_label is not None


def _contract_not_found_message(
    contract: str, profile: str, pipeline_label: str | None = None, resolved_to: str | None = None
) -> str:
    """The one wording of a bound skill's not-found refusal, shared by every path that raises it."""
    message = f"Skill not found for contract '{contract}'"
    if pipeline_label is not None:
        message += f" in pipeline '{pipeline_label}'"
    if resolved_to is not None:
        message += f" resolved to '{resolved_to}'"
    return f"{message} (binding profile '{profile}')"


def _bound_skill_reference(
    workspace_root: Path,
    pipeline_path: Path,
    contract: str,
    binding_profile: str | None,
    pipeline_label: str | None = None,
) -> _BoundSkill:
    """Resolve *contract* through the pipeline at *pipeline_path*'s binding, as the engine does.

    Returns the ``<pack>:<node path>`` reference the engine would run and the binding
    profile it came from: the explicit one, else the pipeline's declared
    ``binding_profile``, else ``default``. An unknown profile, or a contract the
    profile cannot resolve, is ``not_found`` naming both -- never a silent
    fall-back to the bare workspace lookup.

    A profile that maps the contract to a scripted mock workflow (the ``mock``
    pseudo-pack) has no skill to open, because the node then runs no agent.
    Generated pipelines declare the mock profile as their default, so the skill
    shown is the one the pipeline's ``default`` profile maps the contract to.
    """
    body = _read_pipeline_yaml_body(pipeline_path)
    declared_profile = body.get("binding_profile")
    profile = (
        binding_profile
        or (declared_profile.strip() if isinstance(declared_profile, str) else "")
        or _PRODUCTION_BINDING_PROFILE
    )
    not_found = _contract_not_found_message(contract, profile, pipeline_label)
    pipeline_name = body.get("id")
    if not isinstance(pipeline_name, str) or not pipeline_name.strip():
        raise _SkillRefusal("not_found", f"{not_found}: pipeline declares no id")
    pipeline_name = pipeline_name.strip()
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    binding = _load_profile_binding(workspace_root, pipeline_name, pack, profile, not_found)
    reference = _resolve_contract_reference(contract, pack, binding)
    if reference is not None and reference.startswith(f"{_MOCK_WORKFLOW_PACK}:"):
        profile = _PRODUCTION_BINDING_PROFILE
        not_found = _contract_not_found_message(contract, profile, pipeline_label)
        binding = _load_profile_binding(workspace_root, pipeline_name, pack, profile, not_found)
        reference = _resolve_contract_reference(contract, pack, binding)
    if reference is None:
        raise _SkillRefusal(
            "not_found", f"{not_found}: no binding entry and the pipeline is outside any pack"
        )
    return _BoundSkill(reference, profile, pipeline_label)


def _requested_node_run(msg: dict) -> tuple[str, str] | None:
    """The ``(run_id, node_run_id)`` a skill request names, or ``None`` when it names neither.

    The two are sent together, as non-empty strings, and never with ``pipeline_id``: an
    ambiguous request must not silently pick one context.
    """
    run_id = msg.get("run_id")
    node_run_id = msg.get("node_run_id")
    if run_id is None and node_run_id is None:
        return None
    for name, value in (("run_id", run_id), ("node_run_id", node_run_id)):
        if not isinstance(value, str) or not value.strip():
            raise _SkillRefusal(
                "invalid_reference",
                f"run_id and node_run_id are sent together as non-empty strings ({name} is not)",
            )
    if msg.get("pipeline_id") is not None:
        raise _SkillRefusal(
            "invalid_reference", "run_id and node_run_id cannot be combined with pipeline_id"
        )
    return run_id, node_run_id


def _bound_node_run_skill(
    record, context: NodeRunPipelineContext, contract: str, node_run_id: str
) -> _BoundSkill:
    """Resolve *contract* through the pipeline *context*'s node run belongs to."""
    workspace_root = Path(record.workspace_path)
    try:
        reference = called_pipeline_reference(
            context.snapshot, context.node_runs, context.run_id, context.variable_scope
        )
    except ScopeNotFoundError:
        raise _SkillRefusal(
            "not_found",
            f"Skill not found for contract '{contract}': node run '{node_run_id}' belongs to "
            "no pipeline its run recorded",
        ) from None
    if reference is None:
        label = record.pipeline_config
        pipeline_path = pipeline_yaml_path(workspace_root, record.pipeline_config)
    else:
        label = reference
        resolution = resolve_pipeline_reference(workspace_root, reference)
        if resolution is None:
            raise _SkillRefusal(
                "not_found",
                f"Skill not found for contract '{contract}': pipeline '{reference}' "
                "resolves to no file",
            )
        pipeline_path = resolution.path
    return _bound_skill_reference(
        workspace_root,
        pipeline_path,
        contract,
        context.binding_profile,
        pipeline_label=label,
    )


def _mock_profile_launch_notice(
    workspace_root: Path, pipeline_config: str, resolved_profile: str
) -> str | None:
    """The launch notice for a run that resolved *resolved_profile* on its own, or ``None``.

    REQ-BUG-030 AC-004: a caller that passed no profile may not know the resolved one maps
    contracts reached in the run tree to scripted mock workflows, where no agent runs.
    """
    pipeline_path = pipeline_yaml_path(workspace_root, pipeline_config)
    if not run_tree_reaches_mock_workflows(workspace_root, pipeline_path, resolved_profile):
        return None
    return (
        f"Binding profile '{resolved_profile}' maps contracts of this run to mock workflows, "
        f"so no real agent runs them. Pass --binding-profile <name> to choose another profile."
    )


async def _resolve_skill_file(
    workspace_root: Path,
    skill_ref: str,
    bound: _BoundSkill | None = None,
) -> _ResolvedSkill:
    """Resolve *skill_ref* to its context.md exactly as the engine does.

    *bound*, when given, is what :func:`_bound_skill_reference` produced for
    *skill_ref* as a node contract. Only then may the node path carry forward
    slashes (a pack-nested node such as
    ``release-notes/collect_changes``), the resolved file must
    stay under the resolving pack's ``nodes`` directory, and a file under the
    project's config root is accepted as well as one under the workspace, provided it
    came from a node-run request (``bound.from_node_run``).

    Raises ``_SkillRefusal`` with code ``invalid_reference``, ``not_found`` or
    ``outside_workspace``.
    """
    lookup_ref = bound.reference if bound is not None else skill_ref
    try:
        pack, node = _parse_node_reference(lookup_ref)
    except _ContractValidationError as exc:
        raise _SkillRefusal("invalid_reference", str(exc)) from None
    if bound is not None:
        well_formed = (
            _skill_path_segments_are_safe(skill_ref)
            and pack is not None
            and _skill_path_segments_are_safe(pack)
            and "/" not in pack
            and _skill_path_segments_are_safe(node)
        )
    else:
        well_formed = all(
            segment is None or not (segment == ".." or "/" in segment or "\\" in segment)
            for segment in (pack, node)
        )
    if not well_formed:
        raise _SkillRefusal("invalid_reference", f"Skill reference '{skill_ref}' is malformed")
    found = await asyncio.to_thread(_node_artifact, workspace_root, lookup_ref, "context.md")
    if found is None:
        if bound is not None:
            raise _SkillRefusal(
                "not_found",
                _contract_not_found_message(
                    skill_ref, bound.profile, bound.pipeline_label, resolved_to=lookup_ref
                ),
            )
        raise _SkillRefusal("not_found", f"Skill not found: {skill_ref}")
    resolved = await asyncio.to_thread(found.resolve)
    if bound is not None and not await asyncio.to_thread(
        _is_under_pack_nodes, workspace_root, pack, resolved
    ):
        raise _SkillRefusal(
            "outside_workspace", f"Skill '{skill_ref}' resolves outside its pack's nodes directory"
        )
    resolved_root = await asyncio.to_thread(workspace_root.resolve)
    try:
        relative = resolved.relative_to(resolved_root)
    except ValueError:
        relative = None
    if relative is not None:
        read_only, reason = await asyncio.to_thread(
            _skill_edit_refusal,
            workspace_root,
            skill_ref,
            pack,
            bound is not None and bound.from_node_run,
        )
        return _ResolvedSkill(resolved, relative.as_posix(), read_only, reason)
    platform_source = platform_pack_source() if pack is not None else None
    if pack is not None and is_first_party_pack(pack) and platform_source is not None:
        platform_root = await asyncio.to_thread(platform_source.resolve)
        try:
            platform_relative = resolved.relative_to(platform_root)
        except ValueError:
            platform_relative = None
        if platform_relative is not None:
            return _ResolvedSkill(
                resolved,
                f"platform:{platform_relative.parts[0]}/{Path(*platform_relative.parts[1:]).as_posix()}",
                True,
                _first_party_skill_refusal_message(skill_ref, pack),
            )
    if (
        bound is not None
        and bound.from_node_run
        and await asyncio.to_thread(is_within_workspace_or_config_root, resolved, workspace_root)
    ):
        read_only, reason = await asyncio.to_thread(
            _skill_edit_refusal, workspace_root, skill_ref, pack, True
        )
        return _ResolvedSkill(resolved, str(resolved), read_only, reason)
    raise _SkillRefusal("outside_workspace", f"Skill '{skill_ref}' resolves outside the workspace")


def _skill_edit_refusal(
    workspace_root: Path, skill_ref: str, pack: str | None, check_generated: bool
) -> tuple[bool, str | None]:
    """Whether a skill of *pack* is read-only, and why.

    A first-party pack ships with the platform. A generated pack (looked up only when
    *check_generated*, which a request naming a node run sets) is rewritten at
    the next generation, so an edit would be lost.
    """
    if pack is None:
        return False, None
    if is_first_party_pack(pack):
        return True, _first_party_skill_refusal_message(skill_ref, pack)
    if check_generated:
        refusal = generated_pack_refusal(workspace_root, pack, f"edit skill '{skill_ref}'")
        if refusal is not None:
            return True, refusal
    return False, None


def _is_under_pack_nodes(workspace_root: Path, pack: str | None, resolved: Path) -> bool:
    """Whether *resolved* lies under a ``nodes`` directory of *pack*'s layers."""
    if pack is None:
        return False
    for root in pack_roots(workspace_root, pack):
        try:
            resolved.relative_to((root / "nodes").resolve())
        except ValueError:
            continue
        return True
    return False


@dataclass(frozen=True)
class _BindingCopyPlan:
    """One shipped binding file and the workspace file it copies to."""

    profile: str
    source: Path
    relative_target: str


def _plan_pack_binding_copies(workspace_root: Path, pipeline_config: str) -> list[_BindingCopyPlan]:
    """List the binding files a pack pipeline ships, sorted by profile.

    Only the pack's own layers are read; the flat workspace override is never a
    source. A non-pack address, an unresolvable pipeline or a pack shipping no
    matching binding yields an empty plan.
    """
    split = split_pack_address(pipeline_config)
    if split is None:
        return []
    pack_name, _relative = split
    pipeline_yaml = resolve_pack_address(workspace_root, pipeline_config)
    if pipeline_yaml is None:
        return []
    declared_id = _read_pipeline_yaml_id(pipeline_yaml)
    bindings_dir = resolve_pack_directory(workspace_root, pack_name, "bindings")
    if declared_id is None or bindings_dir is None:
        return []
    prefix = f"{declared_id}."
    suffix = ".binding.yaml"
    plans = []
    for candidate in bindings_dir.iterdir():
        name = candidate.name
        if not (name.startswith(prefix) and name.endswith(suffix) and candidate.is_file()):
            continue
        profile = name[len(prefix) : -len(suffix)]
        if profile and "." not in profile:
            plans.append(_BindingCopyPlan(profile, candidate, f".artalized/bindings/{name}"))
    return sorted(plans, key=lambda plan: plan.profile)


def _path_outside_workspace_error(field: str) -> dict:
    """Build the refusal envelope for a path that escapes its workspace.

    Structured like every other scope denial -- a stable ``code`` plus the
    offending field -- so the refusal is attributable rather than looking like
    an incidental filesystem error.
    """
    return {
        "type": "error",
        "code": "path_outside_workspace",
        "message": f"{field} resolves outside workspace",
        "field": field,
    }


# REQ-SERVER-009 AC-004: configurable per-block size cap on `image` content
# blocks. Mirrors the `_MAX_VARIABLE_VALUE_BYTES` / `VariableSizeError`
# cap-plus-structured-error pattern in store.py; the default (4 MB) is
# overridable via ARTALIZED_HITL_IMAGE_MAX_BYTES for deployments that need a
# different cap without a code change.
_DEFAULT_MAX_CONTENT_BLOCK_IMAGE_BYTES = 4 * 1024 * 1024
_CONTENT_BLOCK_IMAGE_MAX_BYTES_ENV_VAR = "ARTALIZED_HITL_IMAGE_MAX_BYTES"


def _max_content_block_image_bytes() -> int:
    override = os.environ.get(_CONTENT_BLOCK_IMAGE_MAX_BYTES_ENV_VAR)
    if override:
        try:
            return int(override)
        except ValueError:
            pass
    return _DEFAULT_MAX_CONTENT_BLOCK_IMAGE_BYTES


def _hitl_artifact_not_found_error(path: object) -> dict:
    """Build the AC-003 refusal envelope for an unresolvable `file_ref` block."""
    return {
        "type": "error",
        "code": "artifact_not_found",
        "message": f"file_ref artifact not found: {path!r}",
        "field": "content_blocks",
    }


def _validate_hitl_image_block(block: dict, max_bytes: int) -> dict | None:
    """Enforce the AC-004 per-block size cap on a base64-encoded `image` block."""
    data = block.get("data") or ""
    try:
        size = len(base64.b64decode(data, validate=False))
    except (binascii.Error, ValueError):
        # Malformed base64 still bounds the decoded size from above by the
        # encoded length; use that estimate rather than rejecting outright,
        # since AC-004 defines only a size-cap error, not a format error.
        size = (len(data) * 3) // 4
    if size > max_bytes:
        return {
            "type": "error",
            "code": "content_block_too_large",
            "message": f"image content block ({size} bytes) exceeds the {max_bytes}-byte cap",
            "field": "content_blocks",
        }
    return None


def _hitl_history_turn(item: HitLItem) -> dict:
    """One persisted turn as `hitl.history` replays it.

    A turn's structured prompt content (`content_blocks`, REQ-SERVER-009) travels
    with it, so a thread opened on an already-paused node still learns what kind
    of decision the open turn asks for: a `review` gate is answered with
    approve/reject, not a free-text reply. Omitted when the turn has none, as on
    the final `hitl.get` chunk.
    """
    turn: dict = {
        "turn_index": item.turn_index,
        "prompt": item.content,
        "response": item.response,
        "created_at": item.created_at,
        "reprompt": bool(item.reprompt),
    }
    if item.content_blocks:
        turn["content_blocks"] = item.content_blocks
    return turn


def _extract_hitl_choice_option_values(content_blocks: list[dict] | None) -> list[str] | None:
    """Return the offered option values from the first `choice` block, or `None`.

    `None` distinguishes "no choice block was offered" from "a choice block
    was offered with an empty option list" -- both cases reject any submitted
    `selected_choice` as `invalid_choice` (AC-002), but callers may want to
    tell them apart in error messages.
    """
    if not content_blocks:
        return None
    for block in content_blocks:
        if not isinstance(block, dict) or block.get("type") != "choice":
            continue
        options = block.get("options")
        if not isinstance(options, list):
            continue
        values: list[str] = []
        for option in options:
            if isinstance(option, dict) and "value" in option:
                values.append(str(option["value"]))
            elif isinstance(option, str):
                values.append(option)
        return values
    return None


def _validate_hitl_selected_choice(
    selected_choice: object, content_blocks: list[dict] | None
) -> dict | None:
    """Validate a submitted `selected_choice` against the turn's offered options (AC-002).

    Membership only -- no interpretation of the value beyond string equality,
    per the requirement's explicit scope boundary ("server-side choice
    validation beyond membership check" is out of scope).
    """
    offered = _extract_hitl_choice_option_values(content_blocks)
    if offered is None or str(selected_choice) not in offered:
        return {
            "type": "error",
            "code": "invalid_choice",
            "message": f"selected_choice {selected_choice!r} does not match any offered option",
            "field": "selected_choice",
        }
    return None


# REQ-PIPELINE-051: content-block ``type`` marker a review-node HITL item
# carries (written by `artalized_pipeline.runner.create_review_hitl_item`).
# Must stay in sync with `REVIEW_CONTENT_BLOCK_TYPE` there -- the server does
# not import the pipeline package, so the literal is duplicated here in kind,
# the same pattern `hitl_scan.py`'s own docstring already documents for the
# engine/server boundary.
_REVIEW_CONTENT_BLOCK_TYPE = "review"


def _is_review_item(item: HitLItem) -> bool:
    """Return True when `item` is a review-node decision, not a plain dialogue turn.

    AC-006 requires the review decision surface to be visually and
    interactively distinct from the agent-dialogue reply control; this is
    the single discriminator both the UI and `hitl.review.decide` (below)
    use to tell the two apart.
    """
    if not item.content_blocks:
        return False
    return any(
        isinstance(block, dict) and block.get("type") == _REVIEW_CONTENT_BLOCK_TYPE
        for block in item.content_blocks
    )


def _review_block(item: HitLItem) -> dict:
    """Return the `review` content block of a review-node HITL item (empty when none)."""
    for block in item.content_blocks or []:
        if isinstance(block, dict) and block.get("type") == _REVIEW_CONTENT_BLOCK_TYPE:
            return block
    return {}


def _edited_output_refusal(review_block: dict, edited_output: object) -> dict | None:
    """Return the error envelope refusing `edited_output`, or None when it is valid.

    REQ-SERVER-041: a producer declaring a typed output schema (carried on the
    review block as `output_schema`) takes a `{key: value}` edit validated by
    `output_schema.validate_outputs`, the rules the engine applies on node
    exit; a producer without one takes a string replacing its in-band output;
    a producer that declares no in-band output takes no edit at all.

    REQ-PIPELINE-129: when the review block also carries a `decision_form`, the
    edit must additionally satisfy the form (valid rows) and change only the
    choice and text fields of the producer's original rows.
    """
    if review_block.get("in_band") is False:
        return _invalid_edited_output_field(
            "invalid_field", "the reviewed producer declares no in-band output to edit"
        )
    raw_schema = review_block.get("output_schema")
    if not raw_schema:
        if isinstance(edited_output, str):
            return None
        return _invalid_edited_output_field(
            "invalid_edited_output",
            "'edited_output' must be a string for a producer without a typed output schema",
        )
    if not isinstance(edited_output, dict):
        return _invalid_edited_output_field(
            "invalid_edited_output",
            "'edited_output' must be a {key: value} object for a producer with a typed "
            "output schema",
        )
    producer_node_id = str(review_block.get("producer_node_id"))
    try:
        schema = _parse_output_schema(raw_schema, "review block")
        _validate_outputs(schema, edited_output, producer_node_id)
        if review_block.get("decision_form"):
            return _decision_form_edit_refusal(review_block, edited_output, producer_node_id)
    except _OutputValidationError as exc:
        return _invalid_edited_output_field(
            "invalid_edited_output", str(exc), field=f"edited_output.{exc.key}"
        )
    except _OutputSchemaError as exc:
        return _invalid_edited_output_field("invalid_edited_output", str(exc))
    return None


def _decision_form_edit_refusal(
    review_block: dict, edited_output: dict, producer_node_id: str
) -> dict | None:
    """Return the refusal for an edit that breaks the review block's decision form.

    Raises the `output_schema` validation errors for the caller to translate.
    """
    form = _parse_decision_form(review_block["decision_form"], "review block")
    _validate_decision_form(form, edited_output, producer_node_id)
    original_rows = _original_form_rows(review_block.get("in_band_output"), form.rows)
    if original_rows is None:
        return _invalid_edited_output_field(
            "invalid_edited_output",
            f"the producer's original '{form.rows}' rows cannot be read, so the edit "
            "cannot be verified against its decision form",
        )
    _validate_form_edit(form, original_rows, edited_output[form.rows], producer_node_id)
    return None


def _original_form_rows(in_band_output: object, rows_key: str) -> list | None:
    """Return the producer's original decision rows, or None when unreadable.

    `in_band_output` is the JSON envelope string of the producer's typed outputs;
    an agent producer may store the row list itself as a JSON string, decoded once
    more here.
    """
    rows: object = None
    try:
        envelope = json.loads(in_band_output) if isinstance(in_band_output, str) else None
        rows = envelope.get(rows_key) if isinstance(envelope, dict) else None
        if isinstance(rows, str):
            rows = json.loads(rows)
    except ValueError:
        rows = None
    return rows if isinstance(rows, list) else None


def _invalid_edited_output_field(code: str, message: str, field: str = "edited_output") -> dict:
    """Build the `code` + `field` error envelope for a refused `edited_output`."""
    return {"type": "error", "code": code, "message": message, "field": field}


# A pack name is spliced into `.artalized/packs/{pack}` before that path is
# confined to the workspace root -- but "inside the workspace" is not "inside
# `.artalized/packs/`": `pack=".."` resolves to `.artalized` itself and
# `pack="."` resolves to `packs` itself, both of which pass the workspace
# containment check and are then handed to `shutil.rmtree`. A pack name must
# therefore be constrained to a single, real path segment before it is joined
# into any filesystem path, mirroring the bare-name rule
# `artalized_pipeline.pack_dependencies._validate_pack_name` enforces for
# declared packs (the server does not import that module -- see
# `_parse_third_party_pack_entry` -- so the rule is duplicated here in kind).
_PACK_NAME_PATH_SEPARATORS = ("/", "\\", "\0")
_PACK_NAME_RESERVED = (".", "..")


def _invalid_pack_name_error(pack: str) -> dict | None:
    """Build the refusal envelope when `pack` is not a single safe path segment.

    Returns ``None`` when `pack` is safe to splice into a filesystem path.
    """
    offending = next((sep for sep in _PACK_NAME_PATH_SEPARATORS if sep in pack), None)
    if offending is None and pack not in _PACK_NAME_RESERVED:
        return None
    return {
        "type": "error",
        "code": "invalid_pack_name",
        "message": f"pack must be a single directory name, not a path: {pack!r}",
        "field": "pack",
    }


def _health_check(connection: ServerConnection, request: Request) -> Response | None:
    if request.path == "/health":
        return Response(HTTPStatus.OK.value, "OK", _HEALTH_HEADERS, _HEALTH_BODY)
    return None


# Path serving the pre-authentication discovery document over plain HTTP GET on
# the WebSocket port. Deliberately outside the WebSocket envelope contract: a
# client must be able to read the advertised public API version and the
# authentication mode before presenting any credential, through a surface no
# future major can break.
_DISCOVERY_PATH = "/api"


def _json_response(payload: dict) -> Response:
    body = json.dumps(payload).encode("utf-8")
    headers = Headers([("Content-Type", "application/json"), ("Content-Length", str(len(body)))])
    return Response(HTTPStatus.OK.value, "OK", headers, body)


def _list_test_cases(tests_dir: Path) -> list[dict]:
    """Return a list of test case summaries from *tests_dir*.

    Each entry is ``{"name": str, "filename": str}`` where ``name`` is the
    YAML ``name`` field if present, falling back to the stem of the filename.
    Returns an empty list when the directory does not exist.

    REQ-PLATFORM-018 AC-006.
    """
    if not tests_dir.is_dir():
        return []
    entries: list[dict] = []
    for yaml_path in sorted(tests_dir.glob("*.yaml")):
        try:
            raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError):
            raw = {}
        if not isinstance(raw, dict):
            raw = {}
        name = raw.get("name") or yaml_path.stem
        description = raw.get("description") or ""
        entries.append(
            {
                "filename": yaml_path.name,
                "name": name,
                "description": description,
            }
        )
    return entries


def _base_session_write_errors(workspace_root: Path, yaml_content: str) -> list[str]:
    """Return base_session violations in *yaml_content*, or an empty list.

    REQ-PIPELINE-078 AC-007 (server half): the `pipeline.write` handler must
    refuse the same base_session violations the engine refuses at startup
    (AC-002/AC-008) -- an add-on writing a pipeline through the public API
    must hit the same rule a UI editor's own save validation enforces
    (Open, Governed Add-on Ecosystem parity), and the engine cannot rely on
    a UI having already validated for it (Headless-First Execution).

    Reuses the engine's own parse entry point and validation helpers rather
    than re-walking the graph here -- a second implementation is the thing
    that drifts (see Task 03 rationale). ``load_pipeline_config`` only
    accepts a file path, so the submitted YAML is written to a throwaway
    temp file first; any *other* structural error it raises (a malformed
    node unrelated to base_session) is not this check's concern -- it is
    already caught by the schema validation above and by AC-002 at trigger
    time -- so it is swallowed here rather than surfaced as a bogus
    base_session complaint.

    REQ-PIPELINE-079 AC-003 (editor-save half): a cross-boundary declaration
    is checked on both sides of the `pipeline` node boundary, but only to the
    extent a single YAML document permits. `pipeline.write` receives one
    pipeline -- the caller *or* the callee, never both -- so the in-document
    checks apply here (a `pipeline` node's `base_session` naming a node,
    ancestor, and session-recording check via `_validate_base_session`; a
    malformed `base_session: inputs.<name>` reference, an unconsumed
    `type: session` input, and the one-nesting-level bound via
    `_validate_session_input_references`). The cross-file caller/callee
    *pairing* -- does the callee this caller names actually declare a
    matching `type: session` input, and vice versa -- is NOT checked here:
    that needs both documents loaded together and is the engine's startup
    check (`_validate_subpipeline_base_session`, Task 02), which still runs
    when the pipeline is triggered. This function must not be read as the
    complete gate for AC-003; it narrows what an editor save can catch, it
    does not replace the startup check.
    """
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as tmp_file:
        tmp_file.write(yaml_content)
        tmp_path = Path(tmp_file.name)
    try:
        config = _load_pipeline_config(tmp_path, workspace_root=workspace_root)
    except _PipelineStartupError:
        return []
    finally:
        try:
            tmp_path.unlink()
        except OSError:
            pass

    node_by_id = {node.id: node for node in config.nodes}
    errors: list[str] = []
    _engine_validate_base_session(config, node_by_id, errors)
    _engine_validate_session_bases(config, node_by_id, errors)
    _engine_validate_session_input_references(config, node_by_id, errors)
    return errors


class WebSocketAPI:
    def __init__(
        self,
        registry: PipelineRegistry,
        store: SQLiteStateStore,
        runner: PipelineRunner,
        project_registry: ProjectRegistry,
        deployer: WorkspaceDeployer,
        run_monitor: RunMonitorStore,
        *,
        artalized_root: Path,
        verifier: TokenVerifier,
        session_store: SessionStore,
        on_register_schedule: Callable[[str, str], None] | None = None,
        on_unregister_schedule: Callable[[str], None] | None = None,
        allowed_accounts: frozenset[str] | None = None,
        allowed_origins: Iterable[str] = (),
        owner_email: str | None = None,
        owner_subject: str | None = None,
        on_restart_requested: Callable[[], None] | None = None,
        no_auth: bool = False,
        auth_mode: AuthMode = DEFAULT_AUTH_MODE,
        registration_policy: RegistrationPolicy = DEFAULT_REGISTRATION_POLICY,
        registration_allowlist: frozenset[str] | None = None,
        dev_workspace_path: Path | None = None,
        trust_loopback: bool = True,
        tunnel_state: Callable[[], TunnelState] | None = None,
        worktree_lock_store: WorktreeLockStore | None = None,
        server_updates: ServerUpdates | None = None,
        deep_audit_service: DeepAuditService | None = None,
        audit_patch_service: AuditPatchService | None = None,
    ) -> None:
        self._registry = registry
        # Absent only where nobody said which files hold the operator's `update_check` setting;
        # `update.check` is then refused, because asking anyway could ignore that setting.
        self._server_updates = server_updates
        # The store enforces it; asked here only for what creates no run in the store.
        self._run_start_gate = run_monitor.start_gate
        # The pipelines whose `auto_start` waits for the end of a server upgrade.
        self._deferred_auto_starts: dict[str, asyncio.Task] = {}
        self._deep_audit_service = deep_audit_service
        self._audit_patch_service = audit_patch_service
        self._store = store
        self._runner = runner
        # REQ-PLATFORM-058: read by the worktrees.list verb (wired in a later task).
        self._worktree_lock_store = worktree_lock_store
        self._project_registry = project_registry
        self._deployer = deployer
        self._run_monitor = run_monitor
        # One long-lived instance owns the helper-run tasks, so no request's
        # background task loses its only strong reference when the handler returns.
        self._run_fix_helper = RunFixHelper(
            run_monitor,
            registry,
            lambda *args, **kwargs: self._runner.run(*args, **kwargs),
        )
        self._artalized_root = artalized_root
        self._verifier = verifier
        self._session_store = session_store
        self._on_register_schedule = on_register_schedule
        self._on_unregister_schedule = on_unregister_schedule
        self._home_workspace_lock = asyncio.Lock()
        self._pack_registrations = PackRegistrationLog()
        # One generated-pack reconcile per workspace at a time, keyed by workspace path.
        self._generated_pack_reconciles: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        # Strong references: the event loop keeps only weak ones to a task, and a
        # registration must outlive the connection that asked for it.
        self._pack_registration_tasks: set[asyncio.Task] = set()
        self._allowed_accounts: AllowedAccountsFilter | None = (
            AllowedAccountsFilter(allowed_accounts) if allowed_accounts is not None else None
        )
        # REQ-CLI-011 AC-008: when ``owner_email`` is configured the admin
        # restart endpoint accepts only sessions whose verified email
        # matches. Leaving it ``None`` preserves the trusted-local
        # single-user fallback in which any authenticated session is
        # treated as the workspace owner.
        self._owner_email = owner_email
        # Workspace owner's Google subject. A non-localhost caller is the owner
        # only when its authenticated subject matches this value; localhost
        # connections are always the owner (localhost-trust). Gates allowlist and
        # multi-user-write mutations and the agent-thread write path.
        self._owner_subject = owner_subject
        self._on_restart_requested = on_restart_requested
        # Identity of this server process, reported by ``server.info`` so a client can tell
        # whether a restart replaced the process (pid) or re-executed it in place (start time).
        self._process_id = os.getpid()
        self._started_at = time.time()
        # REQ-PIPELINE-044 AC-009: when no-auth mode is on, sign-in is OPTIONAL —
        # connections are accepted without a verified Google identity so the
        # autonomous e2e runner (and the demo prerequisite scripts) can drive
        # the server with no prior UI login. Anonymous connections share one
        # synthetic "anonymous" session. NEVER enable in production.
        self._no_auth = no_auth
        # Active AI-tool credential mode, fixed at startup. Reported read-only via
        # ``server.info``; the ``auth_mode.set`` endpoint exists only to refuse a
        # runtime change. Distinct from the client connection auth above.
        self._auth_mode = auth_mode
        # Registration access policy, fixed at startup. Gates the
        # ``register_pipeline`` path: owner-only (default), allowlisted (owner
        # plus the server-level registration allowlist), or open. The allowlist
        # is distinct from ``allowed_accounts`` (authentication) and the
        # per-project participant allowlist (multi-user write).
        self._registration_policy = registration_policy
        self._registration_allowlist = registration_allowlist
        # Remote-access mode (REQ-PLATFORM-045): when False, a loopback
        # connection's origin is never honoured as owner trust, because a
        # tunnelled remote connection is indistinguishable from a genuine
        # local one by socket address alone once a tunnel/mesh forwards to
        # loopback server-side. See `_is_trusted_loopback_connection`.
        self._trust_loopback = trust_loopback
        self._tunnel_state = tunnel_state
        self._anonymous_session: Session | None = None
        # Session writes run one at a time. Each can wait for the write lock of the
        # database, and a burst of waiting ones would use up the default thread pool.
        self._session_writes = asyncio.Lock()
        # A withdrawal, a release and a registration run one at a time: each acts on the
        # add-on state it read, and on whether the sessions of the identity are gone.
        # Taken before `_session_writes`, never while holding it.
        self._addon_registry_changes = asyncio.Lock()
        self._clients: set[ServerConnection] = set()
        self._connected_at: dict[ServerConnection, str] = {}
        # Set by the process that serves, which also stores it in a file for the owner's programs.
        self.local_credential: str | None = None
        self._allowed_origins = frozenset(origin.rstrip("/").lower() for origin in allowed_origins)
        # Connections from this computer that are not the operator's own programs.
        self._untrusted_local_connections: set[ServerConnection] = set()
        self._dev_workspace_path = dev_workspace_path
        # Bind address reported read-only by ``config_show``. Defaulted here so
        # the handler resolves before ``start()`` (used by tests) and overwritten
        # with the effective host/port when the WebSocket server binds.
        self._bind_host: str = _DEFAULT_HOST
        self._bind_port: int = _DEFAULT_PORT
        # Per-connection auth state. Populated on successful auth/resume,
        # cleared when the WS closes. Broadcasts target only authenticated
        # connections so unauth'd clients can't observe HitL items.
        self._authenticated: dict[ServerConnection, Session] = {}
        # The session and add-on identity of the request a connection is handling.
        # Set by `_dispatch` for the duration of the handler; one connection
        # handles one request at a time.
        self._request_callers: dict[ServerConnection, tuple[Session, str | None]] = {}
        # Per-connection add-on classification, memoized as
        # ``(registry_generation, identity_or_None)``. The classification comes
        # from the server-side add-on registry, never from a client-declared
        # flag, so an add-on cannot obtain first-party treatment by omitting the
        # flag. The memo is keyed by the store's add-on registry generation
        # rather than held for the life of the socket: registering an identity
        # as an add-on must confine its already-open sessions, exactly as
        # revoking a grant already denies the next request.
        self._addon_connections: dict[ServerConnection, tuple[int, str | None]] = {}
        # Every add-on identity a socket has *ever* been bound to, held for the
        # life of the socket and deliberately independent of the session. The
        # memo above dies with the session (`logout` drops it), which left two
        # holes: `_unbind_addon_connections` could not see a socket that logged
        # out just before its identity was withdrawn, and that same socket could
        # then re-authenticate as a first-party principal. This map
        # answers "was this connection ever an add-on?" for the whole lifetime,
        # which is what makes the never-re-classified guarantee hold literally.
        self._addon_sockets: dict[ServerConnection, str] = {}
        # Per-identity grant set, memoized as ``(grant_generation, grants)``.
        # Keyed by the store's grant generation rather than time-bounded, so a
        # revocation invalidates it in the same call that removes the row. This
        # takes the SQLite grant read off the streaming push path, which
        # previously issued one per pushed event per add-on.
        self._addon_grant_cache: dict[str, tuple[int, list[AddonGrantRow]]] = {}
        # Resolved workspace scope per pipeline, memoized as
        # ``(workspace_mapping_generation, scope)``. Every scope resolver funnels
        # into the pipeline -> project dereference, so caching it here covers all
        # of them -- including `_resolve_event_scope`'s highest-priority
        # dereference, the `pipeline_id` branch that `run_state_changed` pushes
        # take and that the previous placement missed entirely.
        # Generation-keyed for the same reason `_addon_grant_cache` is: a write
        # cannot survive the re-registration it races with. Only a
        # resolved scope is cached; the ``GLOBAL_SCOPE`` fallback means "not
        # resolvable yet" and must stay retryable.
        self._pipeline_scope_cache: dict[str, tuple[int, str]] = {}
        # The one-hop handle dereferences that feed the cache above. Both are
        # immutable facts -- a run belongs to one pipeline and a node run to one
        # run for their whole lives -- so they need no generation guard. Together
        # they take the whole run -> pipeline -> project chain off the streaming
        # push path, which previously issued it per pushed event.
        self._run_pipeline_cache: dict[str, str] = {}
        self._node_run_pipeline_cache: dict[str, str] = {}
        # The pack a pipeline was installed from, memoized by pipeline_id with
        # no generation guard: unlike workspace scope, pack provenance is set
        # once at registration and never rewritten by a later save_pipeline
        # call, so the fact cannot go stale under this cache the way scope
        # could if it were cached the same way.
        self._pipeline_pack_cache: dict[str, str] = {}
        self._server = None
        # Pipeline inputs schema cache keyed by pipeline_id.
        # Populated at registration time; invalidated on re-registration.
        self._inputs_schema_cache: dict[str, list[InputDescriptor]] = {}
        # The (mtime_ns, size) of the pipeline file each cached schema was scanned from,
        # so a run start re-scans only a file that changed since (REQ-SERVER-043).
        self._inputs_schema_file_key: dict[str, tuple[int, int]] = {}
        # Registrations whose startup priming has not finished, keyed by pipeline_id.
        # The event is set once the registration's schema is cached or its address is
        # recorded as unresolved, so a trigger or a scan waits for it instead of reading
        # an absent cache.
        self._priming_pending: dict[str, asyncio.Event] = {}
        self._priming_task: asyncio.Task | None = None
        # Pipeline traits are deliberately NOT memoized. The `interactive`
        # trait is derived transitively -- the walk recurses into every
        # `type: pipeline` node's nested YAML -- so an edit to a nested
        # pipeline changes an invoking pipeline's trait without touching that
        # pipeline's own file. No invalidator keyed on the written file can see
        # that dependency, so any cache here drifts from the nodes the trait is
        # derived from (REQ-CLI-017 AC-005). The derivation is a read-only YAML
        # walk run once per launch, not per event.
        # Per-session deprecation tracking (session token → warned once).
        self._scan_hitl_deprecated_sessions: set[str] = set()
        self._hitl_inputs_deprecated_sessions: set[str] = set()
        # Subscription tables: scope_id -> set of subscribed connections.
        self._project_subs: dict[str, set[ServerConnection]] = {}
        self._pipeline_subs: dict[str, set[ServerConnection]] = {}
        self._run_subs: dict[str, set[ServerConnection]] = {}
        # Pack-capability subscriptions, keyed by `<project_id>|<pack>|<capability>`.
        # The key leads with the project precisely so its authorization scope is
        # a string split rather than a store lookup -- the revocation-teardown
        # sweep resolves every key on every grant change, and a tier that needed
        # a query per key would put SQLite reads on that path.
        self._pack_subs: dict[str, set[ServerConnection]] = {}
        self._account_subs: set[ServerConnection] = set()
        # Last-pushed fingerprint of each subscribed capability's watch
        # condition. Change detection is server-owned: a differing fingerprint is
        # what triggers the single handler invocation whose result is then shared
        # across every current subscriber of that capability and scope.
        self._known_pack_watch_fingerprints: dict[str, str] = {}
        # Subscription keys whose watch is being served right now. A pack handler
        # is untrusted code that may run for its whole budget, so a key still in
        # flight is skipped by the next cycle rather than re-entered. Each key is
        # released as its own coroutine finishes, never as a batch, so a hung
        # handler delays only its own subscribers.
        self._pack_watches_in_flight: set[str] = set()
        # Every blocking call made on behalf of pack-provided code runs here
        # rather than on the loop's default executor: handler subprocesses for
        # both verbs, and the pack-declared filesystem walks behind
        # `watch_fingerprint` / `load_pack_capabilities`. The default pool stays
        # reserved for the platform's own work -- the run-state poll loop and
        # every store read -- so untrusted pack code can never starve the pushes
        # that every connected client depends on.
        self._pack_executor = ThreadPoolExecutor(
            max_workers=_MAX_CONCURRENT_PACK_BLOCKING_CALLS,
            thread_name_prefix="pack-capability",
        )
        # Concurrent subscription serves the watch poller allows itself, so the
        # subscribe path cannot claim every worker of the pack executor and leave
        # an interactive `pack.query` queued behind it. Held for the whole serve
        # -- declaration load, fingerprint walk and handler invocation alike --
        # because all three are pack-provided blocking work drawing on the same
        # executor.
        self._pack_watch_slots = asyncio.Semaphore(_MAX_CONCURRENT_PACK_WATCH_SERVES)
        # Consecutive failed invocations per subscription key, so a
        # deterministically broken handler stops retrying its change at 1 Hz
        # forever. Reset by a successful serve, and dropped with the key.
        self._pack_watch_failures: dict[str, int] = {}
        # Watch-poll cycles started but not yet finished. A cycle is deliberately
        # not awaited by its loop (a slow handler must not hold up the next
        # cycle's other subscriptions), so the loop keeps the references the
        # event loop would otherwise drop, and `stop()` has something to cancel.
        self._pack_watch_cycles: set[asyncio.Task] = set()
        # Last-known run-level states for change detection (AC-007), tracked
        # per subscriber tier. Keying change detection per tier (rather than a
        # single shared cache) keeps the tier loops in `_check_run_state_changes`
        # independent: a run-scope subscriber (e.g. the `artalized run` CLI blocking on
        # a terminal state) must observe the run's terminal transition even when
        # a UI is concurrently subscribed at pipeline/project scope for the same
        # run. With a shared cache the earlier tier loop in the cycle consumes
        # the transition and the run-scope loop never pushes, hanging the CLI.
        # Symmetric with how `_known_node_run_states` is already per-node.
        self._known_run_states_project: dict[str, str] = {}
        # REQ-PLATFORM-059: project -> line_id -> last wire dict pushed as line_of_work_changed.
        self._known_lines_project: dict[str, dict[str, dict]] = {}
        self._known_run_states_pipeline: dict[str, str] = {}
        self._known_run_states_run: dict[str, str] = {}
        # REQ-PIPELINE-107: last audit `{status, progress}` pushed per run, one cache per
        # subscriber tier so a change consumed by one tier still reaches the others.
        self._known_run_audits_project: dict[str, dict] = {}
        self._known_run_audits_pipeline: dict[str, dict] = {}
        self._known_run_audits_run: dict[str, dict] = {}
        # REQ-PIPELINE-076: the cached value is `(status, usage_signature)`,
        # not bare `status` -- a still-`running` node whose usage grows
        # (live token accumulation) must still re-broadcast even though its
        # status hasn't changed, or AC-004's live update would never fire.
        self._known_node_run_states: dict[str, tuple] = {}
        # REQ-PIPELINE-058: per-node-run high-water mark of the last-broadcast
        # output-chunk `seq`, so the poll loop broadcasts each persisted agent
        # output chunk exactly once. Keyed by node_run_id because `seq` is
        # per-node-run (each node run restarts at 0), mirroring the per-node
        # keying of `_known_node_run_states`.
        self._known_output_chunk_seq: dict[str, int] = {}
        # Incident-creation watermark. `None` until the first poll baselines
        # against the store, so pre-existing incidents are not re-announced
        # after a server restart.
        self._known_max_incident_id: int | None = None
        # The incidents open at the last poll, by id, with their run's registry
        # pipeline id. `None` until the first poll.
        self._known_open_incidents: dict[int, str | None] | None = None
        self._poll_task: asyncio.Task | None = None
        self._pack_watch_task: asyncio.Task | None = None
        self._generated_pack_task: asyncio.Task | None = None
        # REQ-PIPELINE-131: ends open Message Batches jobs and resumes the runs waiting on them.
        self._batch_poller = BatchJobPoller(
            run_monitor,
            runner,
            control_kwargs=_run_level_control_kwargs,
        )
        # The one dispatch table for the public API. First-party clients and
        # add-ons are routed through it identically; the only difference is that
        # an add-on connection passes a capability check on the way in. There is
        # deliberately no second, add-on-specific table to bypass it.
        self._handlers: dict[str, Callable] = {
            "register_pipeline": self._handle_register,
            "trigger_pipeline": self._handle_trigger,
            "list_pipelines": self._handle_list,
            "hitl.get": self._handle_hitl_get,
            "hitl.history": self._handle_hitl_history,
            "hitl.respond.message": self._handle_hitl_respond_message,
            "hitl.respond.accept": self._handle_hitl_respond_accept,
            "hitl.review.decide": self._handle_hitl_review_decide,
            "list_installed_packs": self._handle_list_installed_packs,
            "packs.readiness": self._handle_packs_readiness,
            "list_available_packs": self._handle_list_available_packs,
            "list_contracts": self._handle_list_contracts,
            "list_projects": self._handle_list_projects,
            "add_project": self._handle_add_project,
            "rename_project": self._handle_rename_project,
            "remove_project": self._handle_remove_project,
            "install_packs": self._handle_install_packs,
            "install_third_party_pack": self._handle_install_third_party_pack,
            "register_pack": self._handle_register_pack,
            "deploy_pack": self._handle_deploy_pack,
            "pack_registration_status": self._handle_pack_registration_status,
            "remove_pack": self._handle_remove_pack,
            "repair_project_config": self._handle_repair_project_config,
            "runs.list": self._handle_runs_list,
            "worktrees.list": self._handle_worktrees_list,
            "lines.list": self._handle_lines_list,
            "runs.get": self._handle_runs_get,
            "runs.dag": self._handle_runs_dag,
            "runs.usage": self._handle_runs_usage,
            "node_history.list": self._handle_node_history_list,
            "node_history.get": self._handle_node_history_get,
            "node_history.storage": self._handle_node_history_storage,
            "node_history.analytics": self._handle_node_history_analytics,
            "node_history.compare": self._handle_node_history_compare,
            "node_history.replay": self._handle_node_history_replay,
            "node_history.replay_comparison.get": self._handle_node_history_replay_comparison_get,
            "node_history.replay_comparisons.list": self._handle_node_history_replay_comparisons_list,
            "pipeline_analytics.rollup": self._handle_pipeline_analytics_rollup,
            "pipeline_audit.get": self._handle_pipeline_audit_get,
            "deep_audit.plan": self._handle_deep_audit_plan,
            "deep_audit.approve": self._handle_deep_audit_approve,
            "deep_audit.get": self._handle_deep_audit_get,
            "deep_audit.list": self._handle_deep_audit_list,
            "audit_patches.plan": self._handle_audit_patches_plan,
            "audit_patches.approve": self._handle_audit_patches_approve,
            "audit_patches.get": self._handle_audit_patches_get,
            "audit_patches.list": self._handle_audit_patches_list,
            "runs.interactions": self._handle_runs_interactions,
            "runs.subscribe": self._handle_runs_subscribe,
            "runs.unsubscribe": self._handle_runs_unsubscribe,
            "runs.cancel": self._handle_runs_cancel,
            "runs.pause": self._handle_runs_pause,
            "runs.resume": self._handle_runs_resume,
            "runs.continue": self._handle_runs_continue,
            "runs.fix": self._handle_runs_fix,
            "runs.enter": self._handle_runs_enter,
            "debug.pause_node": self._handle_debug_pause_node,
            "debug.inspect_paused_node": self._handle_debug_inspect_paused_node,
            "debug.patch_and_resume": self._handle_debug_patch_and_resume,
            "incidents.list": self._handle_incidents_list,
            "incidents.resolve": self._handle_incidents_resolve,
            "incidents.resolve_many": self._handle_incidents_resolve_many,
            "pipeline.read": self._handle_pipeline_read,
            "pipeline.write": self._handle_pipeline_write,
            "pipeline.validate": self._handle_pipeline_validate,
            "skill.read": self._handle_skill_read,
            "skill.write": self._handle_skill_write,
            "script.read": self._handle_script_read,
            "pipeline.bindings.copy_targets": self._handle_pipeline_bindings_copy_targets,
            "pipeline.bindings.copy": self._handle_pipeline_bindings_copy,
            "review_pipeline": self._handle_review_pipeline,
            "stub_run_pipeline": self._handle_stub_run_pipeline,
            "pipeline.scan_hitl": self._handle_pipeline_scan_hitl,
            "pipeline.bindings.list": self._handle_pipeline_bindings_list,
            "pipeline.scan_inputs": self._handle_pipeline_scan_inputs,
            "branches.list": self._handle_branches_list,
            # The generic pack-capability verbs. There is exactly one entry per
            # verb, never one per pack capability: adding a capability is a pack
            # change, so nothing here grows when a pack declares a new one.
            "pack.query": self._handle_pack_query,
            "pack.subscribe": self._handle_pack_subscribe,
            "pack.unsubscribe": self._handle_pack_unsubscribe,
            "node_run.draft.get": self._handle_node_run_draft_get,
            "workspace.browse": self._handle_workspace_browse,
            "workspace.artalized_config": self._handle_workspace_artalized_config,
            "admin_restart": self._handle_admin_restart,
            "server.info": self._handle_server_info,
            "update.check": self._handle_update_check,
            "server.upgrade": self._handle_server_upgrade,
            "auth_mode.set": self._handle_auth_mode_set,
            "logout": self._handle_logout,
            "chat.list_threads": self._handle_chat_list_threads,
            "chat.get_thread": self._handle_chat_get_thread,
            "chat.post_message": self._handle_chat_post_message,
            "chat.mark_read": self._handle_chat_mark_read,
            "pipeline.test.list": self._handle_pipeline_test_list,
            "pipeline.test.read": self._handle_pipeline_test_read,
            "accounts_list": self._handle_accounts_list,
            "account_add": self._handle_account_add,
            "account_remove": self._handle_account_remove,
            "account_sign_out": self._handle_account_sign_out,
            "account_request_ignore": self._handle_account_request_ignore,
            "accounts.subscribe": self._handle_accounts_subscribe,
            "allowlist_add": self._handle_allowlist_add,
            "allowlist_remove": self._handle_allowlist_remove,
            "list_allowlist": self._handle_list_allowlist,
            "allowlist_set_access": self._handle_allowlist_set_access,
            "workspace_multi_user_write_set": self._handle_workspace_multi_user_write_set,
            "workspace_multi_user_write_status": self._handle_workspace_multi_user_write_status,
            "config_show": self._handle_config_show,
            "audit_list": self._handle_audit_list,
            "audit_show": self._handle_audit_show,
            "addon_register": self._handle_addon_register,
            "addon_unregister": self._handle_addon_unregister,
            "addon_release": self._handle_addon_release,
            "list_addons": self._handle_list_addons,
            "addon_grant_add": self._handle_addon_grant_add,
            "addon_grant_revoke": self._handle_addon_grant_revoke,
            "list_addon_grants": self._handle_list_addon_grants,
            "pack_grant_add": self._handle_pack_grant_add,
            "pack_grant_revoke": self._handle_pack_grant_revoke,
            "list_pack_grants": self._handle_list_pack_grants,
            "list_addon_pack_dependencies": (self._handle_list_addon_pack_dependencies),
            "addon_credential_revoke": self._handle_addon_credential_revoke,
        }

    async def start(
        self,
        host: str = _DEFAULT_HOST,
        port: int = _DEFAULT_PORT,
        pre_bound_socket: socket.socket | None = None,
    ) -> None:
        self._bind_host = host
        self._bind_port = port
        if pre_bound_socket is not None:
            # Pass the pre-bound socket directly so there is no close/re-bind
            # race window (OQ-003). host and port must be None when sock= is used.
            self._server = await serve(
                self._handle,
                None,
                None,
                sock=pre_bound_socket,
                process_request=self._process_http_request,
                create_connection=_HealthPreflightConnection,
            )
        else:
            self._server = await serve(
                self._handle,
                host,
                port,
                process_request=self._process_http_request,
                create_connection=_HealthPreflightConnection,
            )
        self._start_priming_inputs_schema_cache()
        self._poll_task = asyncio.create_task(self._run_state_poll_loop())
        self._batch_poller.start()
        self._pack_watch_task = asyncio.create_task(self._pack_capability_watch_loop())
        await self._bind_registered_config_roots()
        await self._reconcile_personal_packs()
        self._generated_pack_task = asyncio.create_task(self._reconcile_every_generated_pack())

    async def _bind_registered_config_roots(self) -> None:
        for project in await asyncio.to_thread(self._project_registry.list):
            bind_config_root(project.workspace_path, project.config_root)

    async def _reconcile_personal_packs(self) -> None:
        """Register the personal packs' pipelines in every registered project (REQ-PACK-022).

        Runs at server start; project registration reconciles the one new project.
        A pack added to or removed from the personal source while the server runs
        therefore takes effect at the next start (D-4). Registrations are database
        rows only: nothing is written into any workspace or config root.

        A project whose workspace directory does not exist yet (the home project's
        is created lazily) is reconciled all the same -- the personal pack resolves
        from its own source, not from the workspace. A failure in one project is
        logged and never stops the server or the other projects.
        """
        personal_names = await asyncio.to_thread(list_usable_personal_pack_names)
        for project in await asyncio.to_thread(self._project_registry.list):
            try:
                await self._reconcile_personal_packs_in(project.workspace_path, personal_names)
            except Exception:  # noqa: BLE001 - one project must not stop startup
                _logger.exception(
                    "personal pack reconciliation failed for %s", project.workspace_path
                )

    async def _reconcile_personal_packs_in(
        self, workspace_path: str, personal_names: list[str]
    ) -> None:
        """Register *personal_names* in one workspace and retire packs that no longer resolve."""
        gone = await asyncio.to_thread(
            self._registered_packs_that_no_longer_resolve, workspace_path
        )
        await self._reconcile_pack_pipelines(
            workspace_path,
            [*personal_names, *(name for name in gone if name not in personal_names)],
            registrant=_SERVER_REGISTRANT,
        )

    async def _reconcile_every_generated_pack(self) -> None:
        """Bring the generated packs of every registered project up to date after a start.

        A changed key registers every pipeline of the pack again, which takes minutes for a
        large pack in several projects, so the server starts its scheduler without waiting for
        it. A failure in one project is logged and never stops the other projects.
        """
        for project in await asyncio.to_thread(self._project_registry.list):
            try:
                errors = await self._reconcile_generated_packs(project.workspace_path)
            except Exception:  # noqa: BLE001 - one project must not stop the others
                _logger.exception(
                    "generated pack reconciliation failed for %s", project.workspace_path
                )
                continue
            for error in errors:
                _logger.warning(
                    "generated pack '%s' of %s: %s: %s",
                    error.pack,
                    project.workspace_path,
                    error.pipeline,
                    error.reason,
                )

    def _registered_packs_that_no_longer_resolve(self, workspace_path: str) -> list[str]:
        """Packs the workspace has live registrations for that no layer holds any more.

        A personal pack deleted from the personal source leaves registrations
        pointing at nothing; naming it to the reconcile retires them, as dropping a
        shipped pipeline does.
        """
        workspace_root = Path(workspace_path)
        gone: list[str] = []
        for record in self._registry.list_by_workspace(workspace_path):
            split = split_pack_address(record.pipeline_config)
            if record.retired or split is None:
                continue
            pack_name = split[0]
            if pack_name not in gone and resolve_pack_root(workspace_root, pack_name) is None:
                gone.append(pack_name)
        return gone

    @staticmethod
    def _is_unresolvable_pack_address(record: PipelineRecord, yaml_path: Path) -> bool:
        """True when *record* is addressed by pack and no layer holds its file."""
        return split_pack_address(record.pipeline_config) is not None and not yaml_path.is_file()

    def _remember_schema_file_key(self, pipeline_id: str, yaml_path: Path) -> None:
        """Record the file stamp the cached schema of *pipeline_id* was scanned from."""
        try:
            stat = yaml_path.stat()
        except OSError:
            self._inputs_schema_file_key.pop(pipeline_id, None)
            return
        self._inputs_schema_file_key[pipeline_id] = (stat.st_mtime_ns, stat.st_size)

    @staticmethod
    def _registration_resolution(record: PipelineRecord) -> tuple[str, str | None, Path]:
        """Resolve *record* now: its registration state, the refusal text or None, its file.

        The state is `quarantined`, `waiting_build`, `unresolved` or `ready`; the text is what
        a run start is refused with, and is None for `ready`. Callers hold the resolution
        scope they need; nothing is stored, so the answer cannot disagree with the files.
        """
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        state = "ready"
        message: str | None = None
        if record.quarantined:
            state = "quarantined"
            message = (
                "pipeline is quarantined: its registrant no longer satisfies the "
                "active registration policy; re-authorization by the owner is required"
            )
        elif not yaml_path.is_file():
            message = waiting_build_message(Path(record.workspace_path), record.pipeline_config)
            if message is not None:
                state = "waiting_build"
            else:
                state = "unresolved"
                message = (
                    f"pipeline {record.id} ({record.pipeline_config}) cannot be run: its "
                    f"pipeline file does not resolve (looked for {yaml_path}), so its "
                    "declared inputs are unknown"
                )
        return state, message, yaml_path

    async def run_start_refusal(self, record: PipelineRecord) -> str | None:
        """The reason a run that nobody asks for in person cannot start, or None.

        Asked by a schedule and by `auto_start`. A pack without its permissions is refused here as
        it is for a person, who can be asked for them.
        """
        refusal = await self._resolution_refusal(record)
        if refusal is None and (missing := await self._missing_pack_permissions(record)):
            refusal = (
                f"the pack '{missing.pack}' lacks permissions: {', '.join(missing.capabilities)}"
            )
            _logger.warning("pipeline %s started no run: %s", record.id, refusal)
        return refusal

    async def _resolution_refusal(self, record: PipelineRecord) -> str | None:
        """The reason a run of *record* cannot start because its file does not resolve, or None.

        Every way a run starts (trigger, schedule, `auto_start`) asks this, so the answer is
        that of the file as it is now, not as it was at server start. A refusal is logged as
        a warning here, once per ask. The query changes no state; a caller about to start a
        run follows a None answer with `refresh_inputs_schema`.
        """
        with run_start_resolution_scope():
            state, message, _ = await asyncio.to_thread(self._registration_resolution, record)
        refusal = message if state in ("unresolved", "waiting_build") else None
        if refusal is not None:
            _logger.warning("pipeline %s started no run: %s", record.id, refusal)
        return refusal

    async def refresh_inputs_schema(self, record: PipelineRecord) -> None:
        """Re-scan the inputs schema of *record* when its file changed since the cached scan."""
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        try:
            stat = await asyncio.to_thread(yaml_path.stat)
        except OSError:
            return
        file_key = (stat.st_mtime_ns, stat.st_size)
        if (
            record.id in self._inputs_schema_cache
            and self._inputs_schema_file_key.get(record.id) == file_key
        ):
            return
        try:
            schema = await self._scan_for_registration(yaml_path, require_readable=False)
        except PipelineValidationError as exc:
            _logger.warning(
                "pipeline %s failed input-schema scan, using an empty schema: %s", record.id, exc
            )
            schema = []
        self._inputs_schema_cache[record.id] = schema
        self._inputs_schema_file_key[record.id] = file_key

    async def _prime_inputs_schema_cache(self) -> None:
        """Populate `_inputs_schema_cache` for every already-registered pipeline.

        REQ-UI-063 bug-001: the cache is otherwise populated ONLY by
        `_finalize_registration`, called from the `register_pipeline` verb's
        handler. A pipeline that was registered by an EARLIER server process
        (the common case: the pipeline registry is persisted in `runs.db`,
        so a restarted server inherits every prior registration) never runs
        that handler again -- `demo/register.sh` and any other idempotent
        registration client skip the RPC entirely once a pipeline with the
        same workspace + config already exists (see `demo/register.sh`).
        Without this priming, `_inputs_schema_cache.get(pipeline_id)` returns
        `None` for that pipeline for the remainder of THIS process's lifetime,
        which silently drops every `source: "context"` / `source: "hitl"`
        descriptor -- a launcher-supplied declared-context-field value (AC-004)
        is then never routed into `resolve_invocation_context`, and the run
        persists no invocation context at all.

        Retired registrations are skipped: they are no longer triggerable
        (`_handle_trigger` refuses them), so priming their schema serves no
        purpose. A pipeline whose YAML fails to scan degrades to an empty
        schema list -- exactly what `_finalize_registration` would have cached
        for it at registration time (`_scan_for_registration` with
        `require_readable=False` already tolerates a missing/malformed file).
        """
        await self._prime_records(self._mark_priming_pending())

    def _mark_priming_pending(self) -> list[tuple[PipelineRecord, asyncio.Event]]:
        """Mark every live registration as awaiting its priming and return them with their events."""
        marked = [
            (record, asyncio.Event()) for record in self._registry.list() if not record.retired
        ]
        self._priming_pending.update({record.id: event for record, event in marked})
        return marked

    async def _prime_records(self, marked: list[tuple[PipelineRecord, asyncio.Event]]) -> None:
        """Prime each marked registration in turn, releasing its waiters when it is done.

        One key scope covers the loop, so the key of a generated pack is resolved once for
        all of its registrations.
        """
        try:
            with listing_resolution_scope():
                for record, event in marked:
                    try:
                        await self._prime_registration(record)
                    except Exception:  # noqa: BLE001 - one registration must not stop the others
                        _logger.exception("startup priming failed for pipeline %s", record.id)
                    finally:
                        self._priming_pending.pop(record.id, None)
                        event.set()
        finally:
            # A cancelled priming must not leave a waiter hanging on a later registration.
            for record, event in marked:
                self._priming_pending.pop(record.id, None)
                event.set()

    async def _prime_registration(self, record: PipelineRecord) -> None:
        """Cache the inputs schema of one registration, resolving its file off the event loop."""
        yaml_path = await asyncio.to_thread(
            pipeline_yaml_path, record.workspace_path, record.pipeline_config
        )
        if not self._priming_still_applies(record):
            return
        if self._is_unresolvable_pack_address(record, yaml_path):
            _logger.warning(
                "startup priming: pipeline %s (%s) cannot be resolved to a pipeline "
                "file; runs of it are refused until the file resolves again",
                record.id,
                record.pipeline_config,
            )
            return
        try:
            schema = await self._scan_for_registration(yaml_path, require_readable=False)
        except PipelineValidationError as exc:
            # A pipeline that validated at registration time but no longer
            # does (its YAML was edited or its pack downgraded out from
            # under it) degrades to an empty schema rather than blocking
            # every other pipeline's priming, or startup itself, over one
            # registration this process did not create.
            _logger.warning(
                "startup priming: pipeline %s failed input-schema scan, "
                "caching an empty schema: %s",
                record.id,
                exc,
            )
            schema = []
        if self._priming_still_applies(record):
            self._inputs_schema_cache[record.id] = schema
            self._remember_schema_file_key(record.id, yaml_path)

    def _priming_still_applies(self, record: PipelineRecord) -> bool:
        """Whether priming may still write *record*'s state.

        Priming runs in the background, so a registration can be finalized (its schema is
        cached by `_finalize_registration`), retired or unregistered while it waits; that
        state is newer than what priming read.
        """
        if record.id in self._inputs_schema_cache:
            return False
        try:
            return not self._registry.get(record.id).retired
        except PipelineNotFoundError:
            return False

    def _start_priming_inputs_schema_cache(self) -> None:
        """Prime the schema cache in the background, off the event loop's critical path.

        The registrations are marked pending before this returns, so a trigger or scan
        that arrives first waits for its registration (`_await_priming`).
        """
        self._priming_task = asyncio.create_task(self._prime_records(self._mark_priming_pending()))

    async def _await_priming(self, pipeline_id: str) -> None:
        """Wait until the startup priming has finished *pipeline_id*, when it has not yet."""
        pending = self._priming_pending.get(pipeline_id)
        if pending is not None:
            await pending.wait()

    async def stop(self) -> None:
        await self._batch_poller.stop()
        await self._run_fix_helper.shutdown()
        background_tasks = (
            self._poll_task,
            self._pack_watch_task,
            self._priming_task,
            self._generated_pack_task,
        )
        for task in (*background_tasks, *self._deferred_auto_starts.values()):
            if task is None:
                continue
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._poll_task = None
        self._pack_watch_task = None
        self._priming_task = None
        self._generated_pack_task = None
        await self._cancel_pack_watch_cycles()
        # Not awaited: a pack handler is untrusted code that may still be inside
        # its whole budget, and server shutdown must not block on it. The
        # subprocesses carry their own timeouts, so the workers do drain.
        self._pack_executor.shutdown(wait=False, cancel_futures=True)
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    def _connection_auth_mode(self) -> ConnectionAuthMode:
        """The mode this instance uses to establish a connecting caller's identity."""
        if self._no_auth:
            return ConnectionAuthMode.NONE
        if isinstance(self._verifier, DevIdentityVerifier):
            return ConnectionAuthMode.DEV_IDENTITIES
        return ConnectionAuthMode.GOOGLE_OAUTH

    def _process_http_request(
        self, connection: ServerConnection, request: Request
    ) -> Response | None:
        """Answer the plain-HTTP paths on the WebSocket port pre-upgrade.

        ``/health`` keeps its liveness reply (now CORS-readable); its ``OPTIONS``
        preflight never reaches this hook because ``websockets`` rejects non-GET
        request lines first, so ``_HealthPreflightConnection`` answers it. The
        discovery path serves the public-API discovery document to any caller,
        before authentication and outside the WebSocket envelope contract, so an
        incompatible client can fail closed without ever presenting a credential.
        """
        if request.path == _DISCOVERY_PATH:
            return _json_response(discovery_document(self._connection_auth_mode()))
        response = _health_check(connection, request)
        if response is None and not self._accepts_origins_of(request):
            _logger.warning(
                "refused a connection from the website %r; list it in 'allowed_origins' of "
                ".artalized/server.json to allow it",
                request.headers.get_all("Origin"),
            )
            response = connection.respond(
                HTTPStatus.FORBIDDEN, "This website may not connect to this Artalized server.\n"
            )
        return response

    def _accepts_origins_of(self, request: Request) -> bool:
        """Whether *request* comes from a program, or from a website the operator listed."""
        return all(
            origin_is_allowed(origin, self._allowed_origins)
            for origin in request.headers.get_all("Origin")
        )

    async def _note_connection_trust(self, ws: ServerConnection) -> None:
        """Record whether loopback trust can apply to *ws*.

        Never to a website, a visitor that a tunnel or proxy passed on, or a sandboxed step.
        """
        if (
            self._trust_loopback
            and self._is_localhost_connection(ws)
            and not await self._is_program_of_the_operator(ws)
        ):
            self._untrusted_local_connections.add(ws)

    def _is_direct_local_connection(self, ws: ServerConnection) -> bool:
        """Whether a program on this computer opened *ws*, as far as the request shows.

        A tunnel that forwards bare TCP leaves no trace in the request.
        """
        return (
            self._is_localhost_connection(ws)
            and ws.request is not None
            and "Origin" not in ws.request.headers
            and is_addressed_locally(ws.request.headers)
        )

    async def _is_program_of_the_operator(self, ws: ServerConnection) -> bool:
        return self._is_direct_local_connection(ws) and await asyncio.to_thread(
            is_operator_process, ws.remote_address[:2], ws.local_address[:2]
        )

    async def broadcast(self, message: dict) -> None:
        # Broadcast only to authenticated connections so unauth'd clients
        # cannot observe HitL items or other server-pushed events. Add-on
        # connections are filtered further: authorization governs egress as well
        # as ingress, so a zero-grant add-on observes nothing it could not have
        # requested.
        if not self._authenticated:
            return
        recipients = await self._authorized_recipients(set(self._authenticated), message)
        if not recipients:
            return
        await self._send_to_recipients(recipients, message)

    async def _handle(self, ws: ServerConnection) -> None:
        self._clients.add(ws)
        self._connected_at[ws] = canonicalize_timestamp(datetime.now(timezone.utc))
        try:
            await self._note_connection_trust(ws)
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    await _send(ws, {"type": "error", "message": "Invalid JSON"})
                    continue
                await self._dispatch(ws, msg)
        finally:
            self._clients.discard(ws)
            self._connected_at.pop(ws, None)
            self._untrusted_local_connections.discard(ws)
            self._remove_subscriptions(ws)
            self._authenticated.pop(ws, None)
            self._addon_connections.pop(ws, None)
            self._addon_sockets.pop(ws, None)

    async def _dispatch(self, ws: ServerConnection, msg: dict) -> None:
        msg_type = msg.get("type")
        # Stamp the request's correlation id for the duration of this dispatch
        # so every `error` reply _send emits below -- from this method, from
        # the handler, or from anything the handler awaits -- names the request
        # that caused it (bug-002). `_handle_runs_list` also reads it to echo
        # the id on its `runs_list` reply (REQ-BUG-039). One connection dispatches its messages
        # sequentially in a single task, so a plain set is correct here; a
        # handler that spawns a background task carries a copy of this context
        # with it. Reset on every message, so a request without an id can never
        # inherit the previous request's.
        request_id = msg.get("request_id")
        _current_request_id.set(request_id if isinstance(request_id, str) else None)
        if msg_type == "auth":
            await self._handle_auth(ws, msg)
            return
        if msg_type == "resume":
            await self._handle_resume(ws, msg)
            return
        if ws not in self._authenticated:
            # REQ-PIPELINE-044 AC-009: in no-auth mode sign-in is optional — bind
            # a synthetic anonymous session so commands work with no handshake.
            if self._accepts_anonymous(ws):
                await self._ensure_anonymous_session(ws)
            elif msg_type == "logout" and _named_session_token(msg) is not None:
                # A client that lost its connection can still sign out: the token it
                # names is all the authority that ending this one session needs.
                await self._handle_logout(ws, msg)
                return
            else:
                await self._refuse_unauthenticated(ws)
                return
        handler = self._handlers.get(msg_type)
        if handler is None:
            await _send(ws, {"type": "error", "message": f"Unknown message type: {msg_type!r}"})
            return
        # Governed add-on enforcement sits here, on the shared dispatch path,
        # between resolving the handler and invoking it. Every add-on request is
        # evaluated against the identity's live grants and recorded in the audit
        # trail; a first-party connection is unaffected.
        addon_identity = await self._addon_identity_for(ws)
        if addon_identity is not None and not await self._authorize_addon_request(
            ws, addon_identity, msg_type, msg
        ):
            return
        if addon_identity is None and not await self._authorize_account_request(ws, msg_type, msg):
            return
        # A `logout` on another connection can end this session during the awaits above.
        if ws not in self._authenticated:
            await self._refuse_unauthenticated(ws)
            return
        self._request_callers[ws] = (self._authenticated[ws], addon_identity)
        try:
            await handler(ws, msg)
        except GenerationError as error:
            # A generated pack's generator refused on a path the handler does not map itself.
            # Escaping here would end the connection and the client would see only a lost
            # connection; the reply carries the generator's own reason instead.
            await _send(ws, {"type": "error", "code": "configuration_error", "message": str(error)})
        finally:
            self._request_callers.pop(ws, None)

    def _request_session(self, ws: ServerConnection) -> Session | None:
        """Return the session that made the request *ws* is handling.

        A `logout` on another connection can end the session while a handler
        awaits. The accepted request still belongs to the caller that sent it, so
        a handler that reads the session after an await reads it here. Whether
        *ws* may receive events is decided on ``_authenticated`` instead.
        """
        caller = self._request_callers.get(ws)
        return caller[0] if caller is not None else self._authenticated.get(ws)

    async def _request_addon_identity(self, ws: ServerConnection) -> str | None:
        """Return the add-on identity that made the request *ws* is handling, or ``None``."""
        caller = self._request_callers.get(ws)
        return caller[1] if caller is not None else await self._addon_identity_for(ws)

    async def _handle_auth(self, ws: ServerConnection, msg: dict) -> None:
        if "addon_token" in msg:
            await self._handle_addon_token_auth(ws, msg)
            return
        if "local_credential" in msg:
            await self._handle_local_credential_auth(ws, msg)
            return
        token = msg.get("id_token")
        if not isinstance(token, str) or not token:
            if self._offline_loopback_bypass_applies(ws):
                # AC-001: an offline client cannot obtain a Google id_token in
                # the first place (getting one is itself a network round-trip),
                # so "no token offered" is the offline signal. A loopback
                # caller in this position is trusted as the workspace owner
                # with no call to Google, the same way `is_owner_caller`
                # already grants loopback unconditional owner status for
                # mutation authorization. A caller that DOES present an
                # id_token still goes through normal verification below,
                # whatever host it connects from -- the bypass only replaces
                # the "missing token" rejection, it never overrides a
                # credential the caller actually chose to present.
                session = await self._create_session(self._offline_owner_identity())
                if not await self._bind_principal(ws, session, msg):
                    return
                await _send(ws, self._auth_ok_payload(ws, session))
                return
            await _send(ws, {"type": "auth_error", "error": "Missing required field: id_token"})
            return
        try:
            identity = await asyncio.to_thread(self._verifier.verify, token)
        except TokenVerificationUnreachableError as exc:
            # AC-003: a transport error verifying against Google (offline, DNS
            # failure) is reported as a distinct, structured `auth_error` rather
            # than the generic verification-failure message below, and never
            # escapes as an unhandled exception.
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "code": "verification_unreachable",
                    "error": str(exc),
                },
            )
            return
        except TokenVerificationError as exc:
            # Some of these messages quote the token, which must not reach the log.
            _logger.warning("refused a sign-in: %.300r", str(exc).replace(token, "<token>"))
            await _send(ws, {"type": "auth_error", "error": str(exc)})
            return
        if not await self._may_sign_in(ws, identity.user_sub, identity.email):
            _logger.warning(
                "refused a sign-in: %.300r may not use this server; the owner can allow it with "
                "`artalized people add` or in Settings, People",
                identity.email,
            )
            await self._refuse_sign_in(
                ws, identity.email, from_addon=msg.get("client_kind") == "addon"
            )
            return
        session = await self._create_session(identity)
        if not await self._bind_principal(ws, session, msg):
            return
        if ws not in self._addon_sockets:
            await self._record_account_event("account.signed_in", session, identity.email)
        await _send(ws, self._auth_ok_payload(ws, session))

    async def _handle_local_credential_auth(self, ws: ServerConnection, msg: dict) -> None:
        """Sign the owner in from a program that read the credential file of this server.

        The value alone is not enough: a visitor through a tunnel, a website and a sandboxed
        step are refused, even when they got hold of it.
        """
        presented = msg.get("local_credential")
        if (
            self.local_credential is None
            or not isinstance(presented, str)
            or not secrets.compare_digest(presented.encode(), self.local_credential.encode())
            or not await self._is_program_of_the_operator(ws)
        ):
            await _send(ws, {"type": "auth_error", "error": "local credential not accepted"})
            return
        session = await self._create_session(self._offline_owner_identity())
        if not await self._bind_principal(ws, session, msg):
            return
        await _send(ws, self._auth_ok_payload(ws, session))

    async def _refuse_sign_in(
        self, ws: ServerConnection, email: str | None, *, from_addon: bool
    ) -> None:
        """Tell a person that they have no access, and put them on the owner's list."""
        is_requested = (
            email is not None
            and not from_addon
            and await asyncio.to_thread(self._store.record_account_request, email)
        )
        await _send(ws, _account_not_authorised_error(email, is_requested=is_requested))
        if is_requested:
            await self._publish_account_requests()

    async def _may_sign_in(self, ws: ServerConnection, user_sub: str, email: str | None) -> bool:
        """Whether an account may use this server.

        The owner always may. What the owner decided with ``account_add`` or ``account_remove``
        comes next. With a list of allowed accounts, every other account has to be on it, and an
        empty list admits nobody else. Without a list, only the operator's own programs on this
        computer may, and the add-ons that the owner registered: any other account that signs in
        from elsewhere is refused.
        Applied at sign-in and again when a saved session is resumed, so a removed account
        loses access.
        """
        if self._owner_subject is not None and user_sub == self._owner_subject:
            return True
        if email:
            decisions = await asyncio.to_thread(self._store.account_access)
            decision = decisions.get(normalized_email(email))
            if decision is not None:
                return decision is AccountAccess.ALLOWED
        if self._allowed_accounts is not None and user_sub != _LOCAL_OWNER_USER_SUB:
            return self._allowed_accounts.is_allowed(email)
        return self._is_trusted_loopback_connection(ws) or await self._is_registered_addon(email)

    async def _is_registered_addon(self, email: str | None) -> bool:
        if not email:
            return False
        row = await asyncio.to_thread(self._store.get_addon_identity, email)
        return addon_namespace_state(row) is AddonNamespaceState.ACTIVE

    def _offline_loopback_bypass_applies(self, ws: ServerConnection) -> bool:
        """Return whether AC-001's offline loopback-trust sign-in applies.

        True only for a *trusted* loopback connection (see
        `_is_trusted_loopback_connection`) while the server runs in
        `oauth-personal` mode. `api-key` mode and every non-trusted-loopback
        caller always verify normally (AC-002) -- this is deliberately
        narrower than `is_owner_caller`, which does not consult the auth mode,
        because the bypass must not widen the credential surface of an
        `api-key` deployment. Remote-access mode (`trust_loopback=False`)
        narrows it further still: no connection is treated as trusted-loopback
        at all, so a caller with no token to offer is never waved through.
        """
        return self._auth_mode == AuthMode.OAUTH_PERSONAL and self._is_trusted_loopback_connection(
            ws
        )

    def _offline_owner_identity(self) -> VerifiedIdentity:
        """Identity minted for an offline loopback owner session (AC-001).

        Prefers the configured `owner_subject` / `owner_email` (OQ-002) so the
        offline session's audit trail matches the real owner and existing
        owner-gated logic (`_is_owner_email`) keeps working unchanged; falls
        back to a synthetic identity when neither is configured, mirroring the
        synthetic `anonymous` identity `_ensure_anonymous_session` mints for
        no-auth mode.
        """
        if self._owner_subject is None and self._owner_email is None:
            return VerifiedIdentity(user_sub=_LOCAL_OWNER_USER_SUB, email=None)
        return VerifiedIdentity(
            user_sub=self._owner_subject or _LOCAL_OWNER_USER_SUB,
            email=self._owner_email,
        )

    async def _handle_addon_token_auth(self, ws: ServerConnection, msg: dict) -> None:
        """Authenticate a registered add-on with its registration credential.

        The non-interactive path: no identity-provider login and no human
        account standing in for the add-on. The token is resolved live against
        the credential store, so a revoked credential is refused on its very
        next presentation. The account allowlist deliberately does not apply --
        the add-on registry *is* the connect-time allowlist for add-ons, and an
        add-on identity is not a human account.

        The credential is an identity carrier only. The session it establishes
        is classified through the same registry-backed ``_bind_principal`` as
        every other connection, and every request it makes still reads the
        grant store: a freshly-authenticated add-on with no grants can do
        nothing beyond connect.
        """
        token = msg.get("addon_token")
        if not isinstance(token, str) or not token:
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "error": "Missing required field: addon_token",
                },
            )
            return
        if "id_token" in msg:
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "error": "Send either id_token or addon_token, not both",
                },
            )
            return
        # No-auth mode issues one shared anonymous session and, per the
        # published contract, never classifies a connection as an add-on.
        # Refuse before touching the credential store so a credential left in
        # the state DB by an earlier auth-enabled run cannot re-open the
        # add-on path.
        if self._no_auth:
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "code": "addon_auth_unavailable",
                    "error": (
                        "no-auth mode cannot classify add-on connections; "
                        "restart the server with authentication enabled to "
                        "authenticate with an add-on credential"
                    ),
                },
            )
            return
        identity = await asyncio.to_thread(self._store.resolve_addon_credential, token)
        if identity is None:
            await _send(ws, _INVALID_ADDON_CREDENTIAL_ERROR)
            return
        session = await self._create_session(
            VerifiedIdentity(user_sub=_addon_subject(identity), email=identity)
        )
        # A withdrawal can have removed the sessions of the add-on before this one was
        # stored. One that comes after this check finds it.
        if await asyncio.to_thread(self._store.resolve_addon_credential, token) != identity:
            try:
                await self._revoke_session(session.token)
            except sqlite3.OperationalError as error:
                # Its token was never sent, so nobody can use the session left behind.
                _logger.warning("could not remove a session of add-on %s: %s", identity, error)
            await _send(ws, _INVALID_ADDON_CREDENTIAL_ERROR)
            return
        if not await self._bind_principal(ws, session, msg):
            return
        await _send(ws, self._auth_ok_payload(ws, session))

    async def _handle_resume(self, ws: ServerConnection, msg: dict) -> None:
        token = msg.get("session_token")
        if isinstance(token, str) and token:
            session = await asyncio.to_thread(self._session_store.get, token)
            if session is not None:
                if not await self._bind_principal(ws, session, msg):
                    return
                await _send(ws, self._auth_ok_payload(ws, session))
                return
            if not self._accepts_anonymous(ws):
                await _send(ws, _UNKNOWN_SESSION_ERROR)
                return
        elif not self._accepts_anonymous(ws):
            await _send(
                ws, {"type": "auth_error", "error": "Missing required field: session_token"}
            )
            return
        # REQ-PIPELINE-044 AC-009: no-auth mode accepts a missing or unknown
        # session_token by binding the shared synthetic anonymous session, so the
        # e2e runner and register scripts resume successfully with no real login.
        #
        # The envelope goes through the single `auth_ok` builder like every other
        # authenticated reply. Hand-building it here omitted `principal`, which
        # left one `auth_ok` on the public surface with a different shape from
        # all the others and gave a client no way to tell "classified as a
        # first-party user" from "not classified at all". The anonymous
        # session is genuinely not an add-on -- it carries no email claim, so it
        # can never resolve to an add-on identity -- so `principal: "user"` is
        # the truthful answer, not a placeholder.
        session = await self._ensure_anonymous_session(ws)
        await _send(ws, self._auth_ok_payload(ws, session))

    async def _bind_principal(self, ws: ServerConnection, session: Session, msg: dict) -> bool:
        """Bind an authenticated session to the connection and classify it.

        A connection is an *add-on principal* when its verified identity is in
        the server-side add-on namespace. The classification is read from that
        namespace, never from ``client_kind`` in the message, so declaring
        nothing buys no first-party privilege. The declaration is still honoured
        in the rejecting direction: a caller that announces itself as an add-on
        but is not registered is refused, which is what makes the registry the
        connect-time allowlist.

        Three bindings are refused outright, and all exist so that
        classification can only ever narrow:

        - On a **no-auth** instance, an identity that would classify as an
          add-on binds as nothing: the published contract says no-auth mode
          never classifies a connection as an add-on, and persisted sessions
          from an earlier auth-enabled run must not resurrect the add-on path
          via ``resume``.
        - A **withdrawn** add-on identity binds as nothing. It is necessarily
          still on the account allowlist, so admitting it as a first-party
          principal would turn withdrawal into the widest grant the server can
          issue. It stays refused until an operator re-registers it as an add-on
          or explicitly releases it back to first-party use.
        - A socket that was **ever** bound to an add-on identity cannot bind to
          a non-add-on principal, whatever identity it now presents. Without
          this, `logout` followed by a fresh `auth` re-classified a live add-on
          connection as first-party within one connection lifetime.

        A session that a ``logout`` or a withdrawal ended during the add-on
        lookup is refused too, and so is a session of an add-on credential whose
        identity has left the namespace. When the namespace changes during the
        lookup, it is read again. Binding ends the subscriptions of another
        person who was signed in on this connection before.

        Returns ``False`` when the connection was rejected, in which case an
        ``auth_error`` has already been sent and nothing was bound.
        """
        registry_generation = None
        while registry_generation != self._store.addon_registry_generation:
            registry_generation = self._store.addon_registry_generation
            row = await self._addon_registry_row(session)
        state = addon_namespace_state(row)
        # No-auth mode never classifies a connection as an add-on, per the
        # published discovery contract. `auth` with an addon_token is already
        # refused upstream, but a session created by credential auth during an
        # earlier auth-enabled run survives a restart (sessions.db and state.db
        # are persistent), so `resume` would otherwise re-open the add-on path
        # on a no-auth instance. This guard covers binding only -- it is one of
        # two enforcement points for the invariant. A connection that binds as
        # first-party can still be re-classified mid-session when the add-on
        # registry generation bumps, so `_resolve_addon_identity` carries a
        # matching no-auth guard for that per-request path.
        if self._no_auth and state is AddonNamespaceState.ACTIVE:
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "code": "addon_auth_unavailable",
                    "error": (
                        "no-auth mode cannot classify add-on connections; "
                        "restart the server with authentication enabled to "
                        "resume or authenticate an add-on session"
                    ),
                },
            )
            return False
        if state is AddonNamespaceState.WITHDRAWN:
            await _send(
                ws,
                {
                    "type": "auth_error",
                    "code": "addon_withdrawn",
                    "error": (
                        "this identity has been withdrawn from the add-on allowlist and "
                        "cannot connect; an operator must re-register it as an add-on "
                        "(`artalized addon register <identity>`) or release it back to "
                        "first-party use (`artalized addon release <identity>`)"
                    ),
                },
            )
            return False
        if state is AddonNamespaceState.ABSENT:
            if session.email and session.user_sub == _addon_subject(session.email):
                await _send(ws, _UNKNOWN_SESSION_ERROR)
                return False
            if msg.get("client_kind") == "addon":
                await _send(
                    ws,
                    {
                        "type": "auth_error",
                        "code": "addon_not_allowlisted",
                        "error": (
                            "this identity is not on the add-on allowlist; register it with "
                            "`artalized addon register <identity>` before connecting as an add-on"
                        ),
                    },
                )
                return False
            if not self._is_anonymous_session(session) and not await self._may_sign_in(
                ws, session.user_sub, session.email
            ):
                await _send(ws, _account_not_authorised_error(session.email))
                return False
            if ws in self._addon_sockets:
                await _send(
                    ws,
                    {
                        "type": "auth_error",
                        "code": "addon_connection_not_reclassifiable",
                        "error": (
                            "this connection was bound to an add-on identity and cannot be "
                            "re-classified as a first-party principal; open a new connection"
                        ),
                    },
                )
                return False
        addon_identity = row.identity if state is AddonNamespaceState.ACTIVE else None
        # Read on the event loop on purpose: an await between the registry lookup or
        # this check and the binding would let a withdrawal or a `logout` in between
        # go unnoticed. The read never waits for a writer.
        if self._session_store.get(session.token) is None:
            await _send(ws, _UNKNOWN_SESSION_ERROR)
            return False
        earlier = self._authenticated.get(ws)
        if earlier is None or earlier.user_sub != session.user_sub:
            self._remove_subscriptions(ws)
        self._authenticated[ws] = session
        self._addon_connections[ws] = (registry_generation, addon_identity)
        if addon_identity is not None:
            self._addon_sockets[ws] = addon_identity
        return True

    async def _addon_identity_for(self, ws: ServerConnection) -> str | None:
        """Return the connection's add-on identity, or ``None``.

        Re-classified whenever the add-on registry has changed since the memo was
        taken, so ``addon_register`` confines an already-open session on its very
        next request with no reconnect.

        Re-classification only ever narrows. Withdrawing an identity must not
        promote its still-open socket to an unconfined first-party principal: an
        add-on that is no longer registered would otherwise gain every grantable
        verb on every workspace, unfiltered pushes and no add-on audit rows --
        more access than it held while registered. The socket's
        lifetime classification in ``_addon_sockets`` is the floor the
        re-resolution can never fall below, so a connection classified as an
        add-on stays one for its lifetime; ``addon_unregister`` ends the session
        outright instead.
        """
        session = self._authenticated.get(ws)
        if session is None:
            return None
        memo = self._addon_connections.get(ws)
        if memo is not None and memo[0] == self._store.addon_registry_generation:
            return memo[1]
        identity = await self._resolve_addon_identity(session)
        if identity is None:
            identity = self._addon_sockets.get(ws)
        # Another person can have signed in during the lookup; their classification stays.
        if self._authenticated.get(ws) is session:
            self._addon_connections[ws] = (
                self._store.addon_registry_generation,
                identity,
            )
        return identity

    async def _resolve_addon_identity(self, session: Session) -> str | None:
        """Return the *active* add-on identity for *session*, or ``None``."""
        # No-auth mode never classifies a connection as an add-on, per the
        # published discovery contract. `_bind_principal` guards binding, but a
        # no-auth instance still accepts optional id_token sign-in, and
        # `addon_register` for that email (reachable via localhost-trust
        # ownership) bumps the registry generation -- without this guard the
        # signed-in connection's next request would re-classify it as an add-on
        # principal mid-session.
        if self._no_auth:
            return None
        row = await self._addon_registry_row(session)
        if addon_namespace_state(row) is not AddonNamespaceState.ACTIVE:
            return None
        return row.identity

    async def _addon_registry_row(self, session: Session) -> AddonIdentityRow | None:
        """Return the add-on namespace row for *session*, active or withdrawn.

        Add-on identities are keyed by the verified email claim, matching how the
        per-project allowlist and the account allowlist already identify
        principals. A session with no email claim can never be an add-on.
        """
        email = session.email
        if not email:
            return None
        return await asyncio.to_thread(self._store.get_addon_identity, email)

    def _auth_ok_payload(self, ws: ServerConnection, session: Session) -> dict:
        """Build the ``auth_ok`` envelope, naming the principal kind.

        The token itself stays a pure identity carrier -- it encodes no
        capability, verb or workspace. ``principal`` merely tells the client how
        the server classified it, so an add-on can report its own confinement;
        the server never reads authorization back out of this or the token.
        """
        return {
            "type": "auth_ok",
            "session_token": session.token,
            "user_id": session.user_sub,
            "principal": "addon" if ws in self._addon_sockets else "user",
        }

    async def _create_session(self, identity: VerifiedIdentity) -> Session:
        """Store a new session of *identity* without holding up the event loop."""
        async with self._session_writes:
            return await asyncio.to_thread(self._session_store.create, identity)

    async def _revoke_session(self, token: str) -> None:
        async with self._session_writes:
            await asyncio.to_thread(self._session_store.revoke, token)

    async def _ensure_anonymous_session(self, ws: ServerConnection) -> Session:
        """Bind (and lazily mint) the shared anonymous session.

        Only reachable when ``no_auth`` is set. All anonymous connections
        share a single synthetic ``anonymous`` session so the sessions table
        does not grow per connection across repeated e2e runs.
        """
        existing = self._authenticated.get(ws)
        if existing is not None:
            return existing
        if self._anonymous_session is None:
            async with self._session_writes:
                # Another first client can have created it while this one waited.
                if self._anonymous_session is None:
                    self._anonymous_session = await asyncio.to_thread(
                        self._session_store.create,
                        VerifiedIdentity(user_sub=_ANONYMOUS_USER_SUB, email=None),
                    )
        self._authenticated[ws] = self._anonymous_session
        return self._anonymous_session

    def _is_anonymous_session(self, session: Session | None) -> bool:
        """Whether *session* is a shared anonymous one, of this server run or an earlier one."""
        return self._no_auth and session is not None and session.user_sub == _ANONYMOUS_USER_SUB

    async def _handle_logout(self, ws: ServerConnection, msg: dict) -> None:
        """End the connection's session and, when it names one, the session of ``session_token``.

        An ended session is gone for every connection open on it. The shared
        anonymous session of no-auth mode is not ended: other clients use it. The
        reply is the same whether or not the named session existed.
        """
        session = self._authenticated.pop(ws, None)
        # Ending a session tears down everything that session established,
        # mirroring the disconnect path in `_handle`. Leaving the socket
        # registered in the subscription tables kept pushing events to a
        # connection whose add-on classification had just been dropped, so the
        # egress filter read it as first-party and delivered every subscribed
        # event unfiltered -- and `_drop_unreadable_addon_subscriptions` could no
        # longer find the connection to revoke either.
        self._remove_subscriptions(ws)
        # Drop the session-scoped classification memo, so a subsequent
        # auth/resume on this socket re-resolves rather than inheriting it. The
        # socket's lifetime add-on record in `_addon_sockets` deliberately
        # survives: it is what keeps a logged-out add-on socket visible to
        # `_unbind_addon_connections` and un-promotable by a later `auth`.
        self._addon_connections.pop(ws, None)
        ended_tokens: set[str] = set()
        if session is not None and not self._is_anonymous_session(session):
            ended_tokens.add(session.token)
        named_token = _named_session_token(msg)
        if named_token is not None:
            named_session = await asyncio.to_thread(self._session_store.get, named_token)
            if not self._is_anonymous_session(named_session):
                # Also when the store no longer knows it: a connection can still be
                # open on a session that has passed its lifetime.
                ended_tokens.add(named_token)
        await self._end_sessions(ended_tokens)
        await _send(ws, {"type": "logged_out"})

    async def _end_sessions(self, tokens: set[str]) -> None:
        """Revoke *tokens* and unbind every connection open on them, leaving the sockets open.

        The order matters: a `resume` that binds before the revocation is found by
        the loop, and one that binds later finds its session gone.
        """
        for token in tokens:
            await self._revoke_session(token)
        for connection, session in list(self._authenticated.items()):
            if session.token in tokens and not self._is_anonymous_session(session):
                self._remove_subscriptions(connection)
                self._authenticated.pop(connection, None)
                self._addon_connections.pop(connection, None)

    async def _refuse_unauthenticated(self, ws: ServerConnection) -> None:
        await _send(
            ws,
            {
                "type": "auth_error",
                "error": "Connection is not authenticated. Send {type: 'auth', id_token: '...'} first.",
            },
        )

    async def _scan_for_registration(
        self, yaml_path: Path, *, require_readable: bool
    ) -> list[InputDescriptor]:
        """Apply the registration-time validation to *yaml_path*.

        Returns the pipeline's inputs schema — the `inputs:` block's own
        descriptors followed by the `context:` block's declared-relevance
        descriptors (REQ-UI-063 AC-001/AC-003), concatenated into one list so
        `pipeline.scan_inputs` (REQ-SERVER-019) exposes both with no new
        WebSocket message type. Raises `PipelineValidationError` when a HITL
        block, an inputs block, or a context block is malformed -- "Fail Fast
        at Startup" per the TRD, so such a pipeline never reaches the
        registered state.

        `require_readable` decides how an unreadable or unparseable file is
        treated. The `register_pipeline` verb tolerates it, preserving the
        register-then-author flow where a caller registers a path before writing
        the YAML. Pack installation does not: the pack shipped the file, so one
        that cannot be read is a defect in the pack and is reported as such.
        """
        try:
            await asyncio.to_thread(scan_pipeline_yaml, yaml_path)
            inputs_schema = await asyncio.to_thread(scan_pipeline_inputs, yaml_path)
            context_schema = await asyncio.to_thread(scan_pipeline_context, yaml_path)
        except HitlScanError as exc:
            raise PipelineValidationError(str(exc), field=exc.field) from exc
        except (FileNotFoundError, OSError, yaml.YAMLError) as exc:
            if require_readable:
                raise PipelineValidationError(
                    f"pipeline file cannot be read or parsed: {exc}"
                ) from exc
            # YAML missing or malformed at non-HITL fields is out of scope here;
            # downstream parse_pipeline_dag returns ([],[]) and the engine
            # catches it at run time.
            inputs_schema = []
            context_schema = []
        try:
            await asyncio.to_thread(read_schedule_cron, yaml_path)
        except ValueError as exc:
            raise PipelineValidationError(str(exc), field="schedule") from exc
        return inputs_schema + context_schema

    async def _finalize_registration(
        self,
        record: PipelineRecord,
        yaml_path: Path,
        inputs_schema: list[InputDescriptor],
    ) -> None:
        """Populate the caches and snapshots a registration is expected to carry.

        Kept separate from the record write so both the `register_pipeline` verb
        and pack installation land the same derived state: the cached inputs
        schema and the DAG snapshot the `runs.dag` request path reads instead of
        touching YAML.
        """
        self._inputs_schema_cache[record.id] = inputs_schema
        self._remember_schema_file_key(record.id, yaml_path)
        # No scope-cache invalidation here on purpose. Registration bumps the
        # store's workspace mapping generation, which supersedes every memoized
        # pipeline scope atomically -- including one being written by a
        # resolution that is still in flight, which an explicit clear() could not
        # reach.
        nodes, edges = await asyncio.to_thread(
            parse_pipeline_dag, yaml_path, workspace_root=Path(record.workspace_path)
        )
        await self._save_dag_snapshot_with_sub_dags(record, nodes, edges)

    async def _save_dag_snapshot_with_sub_dags(
        self, record: PipelineRecord, nodes: list[dict], edges: list[dict]
    ) -> None:
        """Persist a snapshot of *record* carrying its callees' embedded DAGs (REQ-UI-113).

        A pipeline whose ``watchdog:`` block binds a repair pipeline also embeds that pipeline's
        DAG, so a repair run's scope resolves in the run monitor (REQ-UI-116).
        """
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        repair_reference = await asyncio.to_thread(read_watchdog_repair_reference, yaml_path)
        sub_dags = await asyncio.to_thread(
            build_sub_dags,
            nodes,
            Path(record.workspace_path),
            repair_reference=repair_reference,
        )
        groups = await asyncio.to_thread(read_pipeline_groups, yaml_path, nodes)
        await asyncio.to_thread(
            self._run_monitor.save_dag_snapshot, record.id, nodes, edges, sub_dags, groups
        )

    async def _resnapshot_callers_of_written_pipeline(
        self, workspace: str, written_record_ids: set[str]
    ) -> None:
        """Refresh the snapshot of every other registered pipeline that embeds callee DAGs.

        An edited callee changes the topology embedded in its parents' snapshots, so
        the parents are re-snapshotted; a pipeline with no embedded callee is
        untouched. Best-effort per parent: an unreadable parent keeps its snapshot.
        """
        for parent in self._registry.list_by_workspace(workspace):
            if parent.id in written_record_ids or parent.retired:
                continue
            latest = await asyncio.to_thread(
                self._run_monitor.latest_snapshot_for_pipeline, parent.id
            )
            if not latest or not latest.get("sub_dags"):
                continue
            parent_path = pipeline_yaml_path(parent.workspace_path, parent.pipeline_config)
            try:
                nodes, edges = await asyncio.to_thread(
                    parse_pipeline_dag, parent_path, workspace_root=Path(parent.workspace_path)
                )
            except (FileNotFoundError, OSError, yaml.YAMLError):
                continue
            if nodes:
                await self._save_dag_snapshot_with_sub_dags(parent, nodes, edges)

    async def auto_start_if_declared(self, record: PipelineRecord, yaml_path: Path) -> None:
        """Dispatch a run of a pipeline that declares `auto_start`, at registration or server start.

        During a server upgrade the run waits: the upgraded server starts while the upgrade is
        still in progress, so refusing it would lose every `auto_start` run.
        """
        if not await asyncio.to_thread(read_auto_start, yaml_path):
            return
        if await self.run_start_refusal(record) is not None:
            return
        try:
            run_id = await self._activate_run_for_trigger(
                pipeline_id=record.id,
                workspace_path=record.workspace_path,
                pipeline_config=record.pipeline_config,
                trigger_source="api",
            )
        except ConcurrencyKeyRefusal as refusal:
            _logger.warning("auto_start of pipeline %s started no run: %s", record.id, refusal)
            return
        except UpgradeInProgressError as refusal:
            _logger.warning("auto_start of pipeline %s waits: %s", record.id, refusal)
            self._defer_auto_start(record.id)
            return
        if run_id is not None:
            asyncio.create_task(self._runner.run(record.id, run_id=run_id))

    def _defer_auto_start(self, pipeline_id: str) -> None:
        """Start the pipeline once when the upgrade has ended, however often this is asked."""
        if pipeline_id not in self._deferred_auto_starts:
            # A context of its own: the caller's may hold pack keys resolved before the upgrade.
            self._deferred_auto_starts[pipeline_id] = asyncio.create_task(
                self._auto_start_after_upgrade(pipeline_id), context=contextvars.Context()
            )

    async def _auto_start_after_upgrade(self, pipeline_id: str) -> None:
        await self._run_start_gate.wait_until_open()
        self._deferred_auto_starts.pop(pipeline_id, None)
        try:
            record = await asyncio.to_thread(self._registry.get, pipeline_id)
        except PipelineNotFoundError:
            return
        if record.retired or record.quarantined:
            return
        yaml_path = await asyncio.to_thread(
            pipeline_yaml_path, record.workspace_path, record.pipeline_config
        )
        await self.auto_start_if_declared(record, yaml_path)

    async def _refused_during_upgrade(self, ws: ServerConnection) -> bool:
        """Whether a server upgrade is in progress; tells the caller so.

        For what creates no run in the store: that asks the gate itself.
        """
        refusal = await asyncio.to_thread(self._run_start_gate.refusal)
        if refusal is not None:
            await _send_upgrade_refusal(ws, refusal)
        return refusal is not None

    def _sync_declared_schedule(self, pipeline_id: str, yaml_path: Path) -> None:
        """Make the scheduler's entry for *pipeline_id* match the cron its YAML declares.

        The pipeline YAML is the single source of a schedule. A declared cron is registered,
        replacing any earlier one; a YAML that declares none clears any entry, so re-registering
        a pipeline whose schedule was removed stops it firing. An invalid declaration never
        reaches here: `_scan_for_registration` refuses the pipeline first.
        """
        cron = read_schedule_cron(yaml_path)
        if cron is not None and self._on_register_schedule is not None:
            self._on_register_schedule(pipeline_id, cron)
        elif cron is None and self._on_unregister_schedule is not None:
            self._on_unregister_schedule(pipeline_id)

    def _arm_declared_schedule_if_valid(self, pipeline_id: str, yaml_path: Path) -> None:
        """Arm the YAML-declared schedule of a record registered without validation.

        The dev-workspace shortcut registers every pipeline it finds, with no registration-time
        scan, so one with a malformed `schedule:` must be skipped here instead of failing the
        listing request that triggered the provisioning.
        """
        try:
            self._sync_declared_schedule(pipeline_id, yaml_path)
        except ValueError:
            _logger.warning(
                "pipeline %s declares an invalid schedule and was left unscheduled", pipeline_id
            )

    def _resolve_registrant(self, ws: ServerConnection) -> _Registrant:
        """Resolve the caller's registration identity and its policy verdict.

        Shared by every path that creates pipeline records so the registration
        policy is applied uniformly: `register_pipeline` is not the only way to
        create one, and a bulk-registration path that skipped this gate would
        reopen exactly what `owner-only` exists to close.
        """
        session = self._request_session(ws)
        # `via_localhost` is the audit-trail fact (did a program on this computer
        # connect), kept independent of remote-access mode so the
        # audit trail and startup re-validation (`Server._revalidate_registrations`)
        # can replay the trust decision under the mode active at replay time.
        # The permission decision below instead uses the trust-gated flag, so a
        # registrant tunnelled in while remote-access mode is on is never
        # treated as the owner merely for having arrived on loopback.
        is_localhost = (
            self._is_localhost_connection(ws) and ws not in self._untrusted_local_connections
        )
        subject = session.user_sub if session is not None else None
        email = session.email if session is not None else None
        return _Registrant(
            subject=subject,
            email=email,
            via_localhost=is_localhost,
            is_permitted=is_registration_permitted(
                policy=self._registration_policy,
                is_owner=is_owner_caller(
                    is_localhost=is_localhost and self._trust_loopback,
                    session_user_sub=subject,
                    owner_subject=self._owner_subject,
                ),
                caller_email=email,
                registration_allowlist=self._registration_allowlist,
            ),
        )

    async def _send_registration_denied(self, ws: ServerConnection) -> None:
        """Refuse a request that would register pipelines the policy forbids."""
        await _send(
            ws,
            {
                "type": "error",
                "code": "not_authorized",
                "message": (
                    "caller is not permitted to register pipelines under the "
                    f"'{self._registration_policy.value}' registration policy"
                ),
            },
        )

    async def _reconcile_pack_pipelines(
        self,
        workspace_path: str,
        pack_names: list[str],
        *,
        registrant: _Registrant,
        auto_start: bool = True,
        on_pipeline_registered: Callable[[str], None] | None = None,
    ) -> tuple[int, list[PackPipelineError]]:
        """Bring each pack's registrations in line with the pipelines it now ships.

        Installing a pack makes its pipelines usable without the operator
        enumerating them: every pipeline file the pack deployed is registered
        through the same validation, inputs cache, DAG snapshot and auto-start as
        the `register_pipeline` verb.

        Re-installing reconciles. A pipeline present in both versions keeps its
        existing registration -- and therefore its id, run history, schedule and
        DAG snapshot -- rather than being registered a second time. A pipeline
        the new version drops is retired, leaving the observable pipeline list.
        Both are scoped by the pack's own config-path prefix, so other packs'
        registrations and pipelines registered outside any pack are never
        considered.

        Reconciliation is per registration row, not per config path. Because
        `register_pipeline` mints a fresh row on every call, one pack config can
        back several rows; each of them is either retired with the config it
        belongs to or, when the pack still ships it, retired in favour of the one
        canonical row that keeps the config's identity.

        A pipeline that fails validation is collected as an error and skipped;
        the pack's remaining pipelines still register. It is not retired either:
        the pack still ships it, so it is broken rather than gone.

        A generated pack (REQ-PLATFORM-077) is listed through the same path, which generates
        its current key when absent. A generator that fails is collected as one error naming
        the generator's reason, the pack is skipped without retiring what it registered
        earlier, and every other pack still reconciles. A generated pack never auto-starts a
        pipeline, and `auto_start=False` suppresses it for every pack of the call.

        `on_pipeline_registered` is called with `<pack>:<pipeline file>` as each pipeline
        finishes registering, so a background registration can report progress.

        Returns the number of pipelines registered and the per-pipeline failures.
        """
        workspace_root = Path(workspace_path)
        registered_count = 0
        errors: list[PackPipelineError] = []
        generated_names = set(await asyncio.to_thread(generated_pack_names, workspace_root))
        for pack in pack_names:
            shipped, generation_error = await asyncio.to_thread(
                list_pack_pipeline_configs_with_error, workspace_root, pack
            )
            if generation_error is not None:
                errors.append(
                    PackPipelineError(
                        pack=pack, pipeline=GENERATION_ERROR_PIPELINE, reason=generation_error
                    )
                )
                continue
            # REQ-PIPELINE-141: a rejected `config_sources` declaration refuses the whole pack,
            # because every pipeline of it would otherwise start against a mapping that is wrong.
            config_sources_problem = await asyncio.to_thread(
                pack_config_sources_problem, workspace_root, pack, shipped
            )
            if config_sources_problem is not None:
                errors.append(
                    PackPipelineError(
                        pack=pack,
                        pipeline=CONFIG_SOURCES_ERROR_PIPELINE,
                        reason=config_sources_problem,
                    )
                )
                continue
            starts_runs = auto_start and pack not in generated_names
            # Keyed to a *list* of records, never a single one: `register_pipeline`
            # is not idempotent, so one config can back several registration rows.
            # Collapsing them here would leave every row but one unreconciled --
            # un-retired when the pack drops the pipeline, and un-refreshed when it
            # keeps it.
            existing: dict[str, list[PipelineRecord]] = defaultdict(list)
            for record in await asyncio.to_thread(
                self._registry.list_by_config_prefix,
                workspace_path,
                pack_pipeline_config_prefix(pack),
            ):
                existing[record.pipeline_config].append(record)
            for pipeline_config in shipped:
                yaml_path = pipeline_yaml_path(workspace_root, pipeline_config)
                # REQ-CLI-032: a launchable pack pipeline reaches the assistant skill
                # through its purpose and keywords, so one without valid ones is refused.
                launch_findings = await asyncio.to_thread(
                    pack_launch_metadata_problems, [yaml_path]
                )
                if launch_findings:
                    errors.append(
                        PackPipelineError(
                            pack=pack,
                            pipeline=Path(pipeline_config).name,
                            reason="; ".join(problem for _, problem in launch_findings),
                        )
                    )
                    continue
                try:
                    inputs_schema = await self._scan_for_registration(
                        yaml_path, require_readable=True
                    )
                except PipelineValidationError as exc:
                    errors.append(
                        PackPipelineError(
                            pack=pack,
                            pipeline=Path(pipeline_config).name,
                            reason=str(exc),
                        )
                    )
                    continue
                candidates = existing.get(pipeline_config, [])
                record = _canonical_registration(candidates)
                is_new_registration = record is None or record.retired
                if record is None:
                    record = await asyncio.to_thread(
                        self._registry.register,
                        workspace_path,
                        pipeline_config,
                        3,
                        registrant_subject=registrant.subject,
                        registrant_email=registrant.email,
                        registrant_via_localhost=registrant.via_localhost,
                        pack=pack,
                    )
                elif record.retired:
                    record = await asyncio.to_thread(self._registry.set_retired, record.id, False)
                # Any other live row for this config is a stray duplicate: only the
                # canonical one is refreshed below, so leaving the rest listed would
                # publish a pipeline carrying a stale DAG snapshot and inputs schema.
                for duplicate in candidates:
                    if duplicate.id != record.id and not duplicate.retired:
                        await self._retire_registration(duplicate)
                await self._finalize_registration(record, yaml_path, inputs_schema)
                # The schedule is re-read from the YAML on every reconcile, so a kept
                # registration replaces its cron when the pack changed it and drops it
                # when the pack no longer declares one.
                self._sync_declared_schedule(record.id, yaml_path)
                # REQ-PIPELINE-071 AC-011: installing/importing a pack is a
                # write trigger -- reconcile the coverage artifact for every
                # pipeline the pack ships, exactly as saving one does.
                # Best-effort and silent by design here: this method's
                # return shape is shared by three call sites (install,
                # third-party install, project creation), and a
                # stub-coverage failure must never turn an otherwise
                # successful pack install into a reported error (AC-010).
                await asyncio.to_thread(
                    _invoke_stub_coverage_generate_cli, workspace_root, yaml_path
                )
                registered_count += 1
                if on_pipeline_registered is not None:
                    on_pipeline_registered(f"{pack}:{Path(pipeline_config).name}")
                # Only a registration that did not exist a moment ago auto-starts.
                # Re-running every auto_start pipeline on each pack upgrade would
                # turn an install into an unrequested batch of runs.
                if is_new_registration and starts_runs:
                    await self.auto_start_if_declared(record, yaml_path)
            shipped_configs = set(shipped)
            for pipeline_config, records in existing.items():
                if pipeline_config in shipped_configs:
                    continue
                for record in records:
                    if record.retired:
                        continue
                    await self._retire_registration(record)
        await self._regenerate_agent_skill(workspace_path)
        return registered_count, errors

    async def _reconcile_generated_packs(
        self, workspace_path: str, *, registrant: _Registrant = _SERVER_REGISTRANT
    ) -> list[PackPipelineError]:
        """Reconcile each generated pack whose current key is not the one last reconciled.

        The packs listing and every registration path call this (REQ-PLATFORM-077): a pack
        the workspace newly declares registers its pipelines with no further declaration, and
        a pack whose generator inputs changed brings its registrations, schedules and DAG
        snapshots in line with the new key -- added pipelines register, removed ones retire,
        kept ones keep their id and history. Nothing starts a run. A pack whose generator
        fails is left as it was and reported through the returned errors; the key is recorded
        only after a clean reconcile, so the next call retries.

        Calls for one workspace take turns, so a listing during the reconcile after a server
        start waits for it instead of registering the same pipelines a second time.
        """
        async with self._generated_pack_reconciles[workspace_path]:
            return await self._reconcile_changed_generated_packs(workspace_path, registrant)

    async def _reconcile_changed_generated_packs(
        self, workspace_path: str, registrant: _Registrant
    ) -> list[PackPipelineError]:
        workspace_root = Path(workspace_path)
        statuses = await asyncio.to_thread(generated_pack_statuses, workspace_root)
        changed: list[str] = []
        errors: list[PackPipelineError] = []
        for status in statuses.values():
            if status.error is not None:
                errors.append(
                    PackPipelineError(
                        pack=status.pack, pipeline=GENERATION_ERROR_PIPELINE, reason=status.error
                    )
                )
                continue
            last_key = await asyncio.to_thread(
                self._store.generated_pack_reconciled_key, workspace_path, status.pack
            )
            if last_key != status.key:
                changed.append(status.pack)
        if not changed:
            return errors
        _, reconcile_errors = await self._reconcile_pack_pipelines(
            workspace_path, changed, registrant=registrant, auto_start=False
        )
        failed = {error.pack for error in reconcile_errors}
        for pack in changed:
            key = statuses[pack].key
            if pack not in failed and key is not None:
                await asyncio.to_thread(
                    self._store.set_generated_pack_reconciled_key, workspace_path, pack, key
                )
        return [*errors, *reconcile_errors]

    async def _retire_registration(self, record: PipelineRecord) -> None:
        """Drop a registration from the pipeline list and stop its schedule.

        Retiring is the only way a registration leaves the observable list, so
        the schedule teardown belongs with it: a retired pipeline whose cron
        stayed wired would keep firing against a config the pack no longer ships.
        """
        await asyncio.to_thread(self._registry.set_retired, record.id, True)
        if self._on_unregister_schedule is not None:
            self._on_unregister_schedule(record.id)

    async def _handle_register(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config", ".artalized/pipelines/development.yaml")
        max_retries = msg.get("max_retries", 3)
        if not workspace:
            await _send(ws, {"type": "error", "message": "Missing required field: workspace"})
            return
        # Gate registration behind the active access policy BEFORE any side
        # effect, so a disallowed caller creates no pipeline record and registers
        # no workspace path.
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return
        # Validate HITL annotations before persisting the registration record.
        # REQ-PIPELINE-018 AC-006/AC-007: pipelines with malformed HITL nodes
        # never reach the registered state ("Fail Fast at Startup" per TRD).
        # Pipelines whose YAML is missing entirely are still allowed to register
        # to preserve the existing register-then-author flow; HITL validation
        # only fires when the YAML is present and contains hitl nodes.
        # Registering a pack address directly must produce the same record as
        # registering it through a pack install (REQ-PLATFORM-031): resolved, so
        # the DAG snapshot, the cached inputs schema and the auto_start decision
        # all see the YAML rather than a path that exists in no layer.
        yaml_path = pipeline_yaml_path(workspace, pipeline_config)
        try:
            inputs_schema = await self._scan_for_registration(yaml_path, require_readable=False)
        except PipelineValidationError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": str(exc),
                    "field": exc.field,
                },
            )
            return
        # The row records the same bare pack name a pack reconcile stamps, so a
        # capability granted to the pack applies to a hand registration too
        # (REQ-BUG-018). A workspace-owned path belongs to no pack.
        pack_address = split_pack_address(pipeline_config)
        record = self._registry.register(
            workspace,
            pipeline_config,
            max_retries,
            registrant_subject=registrant.subject,
            registrant_email=registrant.email,
            registrant_via_localhost=registrant.via_localhost,
            pack=pack_address[0] if pack_address is not None else None,
        )
        # Snapshot the pipeline DAG at registration so the request path for
        # runs.dag never reads YAML from disk (AC-004, resolved OQ-3).
        await self._finalize_registration(record, yaml_path, inputs_schema)
        self._sync_declared_schedule(record.id, yaml_path)
        await self._regenerate_agent_skill(record.workspace_path)
        await _send(ws, {"type": "pipeline_registered", "pipeline_id": record.id})
        # REQ-PIPELINE-015 AC-002: when the YAML declares auto_start: true,
        # immediately dispatch a run for the freshly-registered pipeline.
        # Send the registration response first so the client sees the new
        # pipeline_id before any state-change broadcasts produced by the run.
        await self.auto_start_if_declared(record, yaml_path)

    async def _handle_runs_enter(self, ws: ServerConnection, msg: dict) -> None:
        """Start a run of a pipeline at an entry plan for work that has no run record (REQ-PIPELINE-136).

        The plan comes from the pipeline's state probe, from the caller's `entry_plan`, or
        both (the caller's plan wins for the nodes it names). It is validated before any run
        row exists; a refused plan creates nothing. `dry_run` answers the plan and creates
        nothing. The trigger's options and refusals apply unchanged.
        """
        request = await self._prepare_start_request(ws, msg, allow_dry_run=True)
        if request is None:
            return
        derived = await self._derive_entry_plan_or_refuse(
            ws, msg, request, from_state_when_unplanned=True
        )
        if derived is None:
            return
        if derived.refusal_code is not None:
            await _send(ws, refusal_frame(derived))
            return
        if msg.get("dry_run"):
            await _send(
                ws,
                {
                    "type": "runs.enter_ok",
                    "pipeline_id": request.record.id,
                    "run_id": None,
                    "dry_run": True,
                    **entry_plan_answer_fields(derived),
                },
            )
            return
        run_id = await self._activate_started_run(ws, request)
        if run_id is None:
            return
        store = IdentityStore(self._run_monitor.db_path)
        await asyncio.to_thread(
            store.record_entry_plan, run_id, derived.to_record(), started_from_entry_plan=True
        )
        self._start_runner(request, run_id)
        await self._send_start_reply(
            ws,
            request,
            {
                "type": "runs.enter_ok",
                "pipeline_id": request.record.id,
                "run_id": run_id,
                "dry_run": False,
                **entry_plan_answer_fields(derived),
            },
        )

    async def _handle_trigger(self, ws: ServerConnection, msg: dict) -> None:
        request = await self._prepare_start_request(ws, msg, allow_dry_run=False)
        if request is None:
            return
        consultation = await self._consult_probe_before_trigger(ws, msg, request)
        if consultation.answered:
            return
        derived = consultation.derived
        run_id = await self._activate_started_run(ws, request)
        if run_id is None:
            return
        if derived is not None and msg.get("fresh") and derived.reported_work():
            store = IdentityStore(self._run_monitor.db_path)
            await asyncio.to_thread(
                store.record_entry_plan,
                run_id,
                derived.to_record(fresh=True),
                started_from_entry_plan=False,
                fresh_over_existing_work=True,
            )
        self._start_runner(request, run_id)
        await self._send_start_reply(
            ws,
            request,
            {"type": "pipeline_triggered", "pipeline_id": request.record.id, "run_id": run_id},
        )

    async def _activate_started_run(
        self, ws: ServerConnection, request: "_StartRequest"
    ) -> str | None:
        """Create the run row of a start; answers the refusal and returns `None` when there is none."""
        record = request.record
        try:
            run_id = await self._activate_run_for_trigger(
                pipeline_id=record.id,
                workspace_path=record.workspace_path,
                pipeline_config=record.pipeline_config,
                trigger_source="api",
                inputs=request.merged_inputs if request.merged_inputs else None,
                invocation_context=request.invocation_context_json,
                binding_profile=request.resolved_profile,
                non_interactive=request.non_interactive,
                **request.run_level_controls,
            )
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return None
        except ConcurrencyKeyHeld as held:
            await _send(ws, _concurrency_key_held_frame(held.concurrency_key, held.holding_run_id))
            return None
        except ConcurrencyKeyEmpty as empty:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_input",
                    "field": empty.input_id,
                    "message": str(empty),
                },
            )
            return None
        if run_id is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Pipeline trigger dropped: concurrency cap reached with drop policy",
                },
            )
        return run_id

    def _start_runner(self, request: "_StartRequest", run_id: str) -> None:
        """Hand the activated run to the runner."""
        asyncio.create_task(
            self._runner.run(
                request.record.id,
                run_id=run_id,
                binding_profile=request.resolved_profile,
                **request.run_level_controls,
            )
        )

    async def _send_start_reply(
        self, ws: ServerConnection, request: "_StartRequest", reply: dict
    ) -> None:
        """Send *reply*, with the mock-profile launch notice when the start carried no profile."""
        if request.active_profile is None:
            launch_notice = await asyncio.to_thread(
                _mock_profile_launch_notice,
                Path(request.record.workspace_path),
                request.record.pipeline_config,
                request.resolved_profile,
            )
            if launch_notice is not None:
                reply["notice"] = launch_notice
        await _send(ws, reply)

    async def _derive_entry_plan_or_refuse(
        self,
        ws: ServerConnection,
        msg: dict,
        request: "_StartRequest",
        *,
        from_state_when_unplanned: bool,
    ) -> BuiltEntryPlan | None:
        """Derive the entry plan of a start; answers the refusal and returns `None` on failure."""
        record = request.record
        caller_plan = parse_entry_plan(msg["entry_plan"]) if msg.get("entry_plan") else None
        try:
            derived = await asyncio.to_thread(
                derive_for_start,
                record.workspace_path,
                record.pipeline_config,
                inputs={key: str(value) for key, value in request.merged_inputs.items()},
                context=InvocationContext.from_json(request.invocation_context_json),
                caller_plan=caller_plan,
                from_state=from_state_when_unplanned and caller_plan is None,
                binding_profile=request.resolved_profile,
                db_path=self._run_monitor.db_path,
            )
        except EntryPlanDerivationFailure as failure:
            await _send(ws, refusal_frame(failure))
            derived = None
        return derived

    async def _consult_probe_before_trigger(
        self, ws: ServerConnection, msg: dict, request: "_StartRequest"
    ) -> _ProbeConsultation:
        """Consult the state probe of a pipeline that declares one before a trigger starts.

        Reported work answers `work_exists`
        unless `fresh: true`, which starts at the first node and records that work existed
        (REQ-PIPELINE-136 AC-007).
        """
        record = request.record
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        consult = msg.get("trigger_source", "api") == "api" and await asyncio.to_thread(
            declares_state_probe, yaml_path, Path(record.workspace_path)
        )
        if not consult:
            return _ProbeConsultation()
        derived = await self._derive_entry_plan_or_refuse(
            ws, msg, request, from_state_when_unplanned=False
        )
        answered = derived is None
        if derived is not None and derived.reported_work() and not msg.get("fresh"):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "work_exists",
                    "message": (
                        "the state probe reports work that exists already; start with "
                        "runs.enter to continue it, or trigger with fresh: true to start over"
                    ),
                    "verb": "runs.enter",
                    "probe_result": derived.probe_results.get(PIPELINE_PROBE_SCOPE),
                    "contradictions": derived.contradictions,
                },
            )
            answered = True
        return _ProbeConsultation(derived=derived, answered=answered)

    async def _prepare_start_request(
        self, ws: ServerConnection, msg: dict, *, allow_dry_run: bool
    ) -> "_StartRequest | None":
        """Resolve and validate everything a run start needs, before any row exists.

        Shared by `trigger_pipeline` and `runs.enter`: the pipeline resolution, the
        authorization and quarantine refusals, the merged and validated inputs, the
        invocation context and worktree lock, and the profile, control, audit and
        entry-plan option checks. Answers the refusal and returns `None` when the start
        may not go on; `allow_dry_run` is true for the verb that takes `dry_run`.
        """
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(ws, {"type": "error", "message": "Missing required field: pipeline_id"})
            return None
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(ws, {"type": "error", "message": f"Pipeline not found: {pipeline_id}"})
            return None

        # A retired registration is no longer part of the pipeline list -- the
        # pack version that shipped it dropped it -- so it resolves by id only
        # for history and is not triggerable.
        if record.retired:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": record.retired_message or f"Pipeline not found: {pipeline_id}",
                },
            )
            return None

        if record.workspace_path == self._project_registry.home_workspace:
            try:
                await self._ensure_home_workspace()
            except DeployerError as exc:
                await _send(ws, {"type": "error", "message": str(exc)})
                return None

        # Per-project visibility allowlist (AC-002/AC-004): a caller who
        # cannot see the pipeline's owning project may not trigger it. A
        # pipeline with no owning project record (never registered through a
        # project) has nothing to enforce and is left unchanged.
        project = await self._resolve_project_for_pipeline(pipeline_id)
        if project is not None:
            session = self._request_session(ws)
            denial = await self._authorize_project_visibility(ws, session, project.id)
            if denial is not None:
                await _send(ws, denial)
                return None

        # A quarantined pipeline (its registrant no longer satisfies the active
        # registration policy) is refused execution until re-authorized.
        if record.quarantined:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_authorized",
                    "message": (
                        "pipeline is quarantined: its registrant no longer satisfies the "
                        "active registration policy; re-authorization by the owner is required"
                    ),
                },
            )
            return None

        await self._await_priming(pipeline_id)
        refusal = await self._resolution_refusal(record)
        if refusal is not None:
            await _send(ws, {"type": "error", "code": "pipeline_unresolved", "message": refusal})
            return None
        await self.refresh_inputs_schema(record)

        # Merge inputs: (new, AC-002) and hitl_inputs: (legacy, AC-005).
        # inputs: wins on key overlap; a single warning per request names duplicates.
        merged_inputs: dict = {}
        hitl_inputs = msg.get("hitl_inputs")
        new_inputs = msg.get("inputs")

        if isinstance(hitl_inputs, dict):
            # Track per-session legacy usage and log deprecation once per session.
            session = self._request_session(ws)
            token = session.token if session is not None else ""
            if token not in self._hitl_inputs_deprecated_sessions:
                self._hitl_inputs_deprecated_sessions.add(token)
                _logger.warning(
                    "trigger_pipeline.hitl_inputs is deprecated; use the 'inputs' field instead"
                )
            merged_inputs.update(hitl_inputs)

        if isinstance(new_inputs, dict):
            if isinstance(hitl_inputs, dict):
                overlap = sorted(set(hitl_inputs.keys()) & set(new_inputs.keys()))
                if overlap:
                    _logger.warning(
                        "trigger_pipeline: 'inputs' and 'hitl_inputs' both present; "
                        "'inputs' wins for overlapping keys: %s",
                        overlap,
                    )
            merged_inputs.update(new_inputs)

        # Validate merged inputs against the registered pipeline's declared schema (AC-002).
        schema = self._inputs_schema_cache.get(pipeline_id)
        if schema is not None:
            error_msg = _validate_trigger_inputs(merged_inputs, schema)
            if error_msg is not None:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": error_msg,
                        "code": "invalid_input",
                    },
                )
                return None

        # REQ-CLI-018 AC-002/AC-004: a terminal caller attaches normalized
        # invocation facts. Resolve them server-side into the versioned
        # invocation-context contract (validating the cwd sits under a
        # registered workspace root and computing the execution worktree) and
        # persist it on the run row. Non-terminal triggers (scheduler,
        # auto_start, UI without facts) omit the field and run unchanged.
        invocation_context_json: str | None = None
        facts = msg.get("invocation_context")

        # REQ-UI-063 AC-004: a launcher-supplied value for a declared
        # `source: "context"` field arrives through the same unified `inputs`
        # map the launcher already sends every other descriptor through (no
        # new WS field). Route it into the SAME `resolve_invocation_context`
        # call a terminal caller's ambient facts go through, so a UI-supplied
        # value and an ambient CLI-supplied value both land in
        # `runs.invocation_context` identically. Context field names never
        # appear in the pipeline's `inputs:`/`variables:` scope (the engine
        # rejects that collision at startup), so they would otherwise be
        # silently inert here.
        context_field_ids = {d.input_id for d in (schema or []) if d.source == "context"}
        context_overrides = {k: v for k, v in merged_inputs.items() if k in context_field_ids}
        if context_overrides:
            facts = dict(facts) if isinstance(facts, dict) else {"cwd": record.workspace_path}
            facts.update(context_overrides)

        if isinstance(facts, dict):
            roots = await asyncio.to_thread(self._project_registry.list)
            try:
                # May spawn git to verify an outside linked worktree, so keep it
                # off the event loop.
                context = await asyncio.to_thread(
                    resolve_invocation_context, facts, [p.workspace_path for p in roots]
                )
            except InvocationContextError as exc:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": str(exc),
                        "code": "invocation_context_unresolved",
                    },
                )
                return None
            invocation_context_json = context.to_json()
            # REQ-CLI-035: a pipeline that declines the occupancy lock is never refused by it,
            # and REQ-PIPELINE-140: neither is one excluded by its concurrency key.
            takes_lock = await asyncio.to_thread(
                pipeline_takes_worktree_lock, record.workspace_path, record.pipeline_config
            ) and not await asyncio.to_thread(
                declares_concurrency_key,
                pipeline_yaml_path(record.workspace_path, record.pipeline_config),
            )
            held = await self._worktree_held_by_other_run(
                lock_key_for(context) if takes_lock else None
            )
            if held is not None:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "worktree_locked",
                        "message": (
                            f"worktree {held['worktree_path']} is held by run {held['run_id']}"
                        ),
                        "worktree_path": held["worktree_path"],
                        "holding_run_id": held["run_id"],
                    },
                )
                return None

        # REQ-PIPELINE-039 AC-005: optional ``binding_profile`` overrides the
        # pipeline-level default for this trigger only. The field supersedes
        # the ``agent_override`` proposal from REQ-PLATFORM-018.
        # REQ-UI-064: parsed and validated BEFORE run activation (rather than
        # after, as originally implemented) so the resolved profile is
        # available at row-creation time and an invalid profile never leaves
        # an activated run behind with no persisted profile value.
        binding_profile = msg.get("binding_profile")
        if binding_profile is not None and (
            not isinstance(binding_profile, str) or not binding_profile.strip()
        ):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "binding_profile must be a non-empty string",
                },
            )
            return None
        active_profile = binding_profile.strip() if isinstance(binding_profile, str) else None

        # REQ-CLI-028 AC-002: the run-level retry limit and compute timeout are
        # validated before activation for the same reason as the profile above.
        control_error = _run_level_control_error(msg)
        if control_error is not None:
            await _send(ws, {"type": "error", "message": control_error, "code": "invalid_input"})
            return None
        run_level_controls = _run_level_control_kwargs(msg)

        # REQ-PIPELINE-152 AC-005: the per-run audit option is removed. A trigger that still
        # carries one is refused before a run row exists, pointing at the deep audit.
        if "audit" in msg:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_input",
                    "field": "audit",
                    "message": (
                        "the per-run audit option is removed; judge chosen nodes of a pipeline "
                        "with `artalized deep-audit` instead"
                    ),
                },
            )
            return None

        # REQ-PIPELINE-126 AC-003: the optional run-level ``non_interactive``
        # flag -- the run has no human, so a gate that declares a
        # non-interactive outcome takes it instead of asking. Validated before
        # activation like the controls above.
        non_interactive = msg.get("non_interactive", False)
        if not isinstance(non_interactive, bool):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_input",
                    "field": "non_interactive",
                    "message": "non_interactive must be a boolean",
                },
            )
            return None

        entry_option_error = _entry_plan_option_error(msg, allow_dry_run=allow_dry_run)
        if entry_option_error is not None:
            await _send(ws, {"type": "error", "code": "invalid_input", **entry_option_error})
            return None

        # REQ-BUG-030 D-1: the run's profile is resolved once, here, by the one rule
        # (`resolve_binding_profile`), and handed explicitly to the row and to the runner.
        # It is resolved here because the launch notice needs it; the store applies the same
        # rule again to an explicit value, so the two layers cannot disagree.
        resolved_profile = await asyncio.to_thread(
            resolve_binding_profile,
            active_profile,
            pipeline_yaml_path(record.workspace_path, record.pipeline_config),
        )
        if not msg.get("dry_run") and await self._refuse_without_pack_permissions(ws, record):
            return None
        return _StartRequest(
            record=record,
            merged_inputs=merged_inputs,
            invocation_context_json=invocation_context_json,
            active_profile=active_profile,
            resolved_profile=resolved_profile,
            run_level_controls=run_level_controls,
            non_interactive=non_interactive,
        )

    async def _missing_pack_permissions(
        self, record: PipelineRecord
    ) -> MissingPackPermissions | None:
        return await asyncio.to_thread(
            missing_permissions_for_run,
            Path(record.workspace_path),
            pipeline_yaml_path(record.workspace_path, record.pipeline_config),
            self._run_monitor.db_path,
        )

    async def _pack_permission_states(
        self, workspace_path: str, pack_names: Iterable[str]
    ) -> list[dict]:
        """What each installed pack asks for, so that a client can ask the owner right away."""
        return await asyncio.to_thread(
            lambda: [
                {
                    "pack": name,
                    **pack_permission_state(Path(workspace_path), name, self._run_monitor.db_path),
                }
                for name in pack_names
            ]
        )

    async def _refuse_without_pack_permissions(
        self, ws: ServerConnection, record: PipelineRecord
    ) -> bool:
        """Refuse a start of a pack that the owner has not given all its permissions.

        Answered before a run exists, so that a client can ask the owner and start again.
        """
        missing = await self._missing_pack_permissions(record)
        if missing is None:
            return False
        may_allow = self._is_owner_person(ws, self._request_session(ws))
        remedy = (
            "allow them with "
            + " and ".join(
                f"`artalized pack grant --capability {capability} --pack {missing.pack}`"
                for capability in missing.capabilities
            )
            if may_allow
            else "only the owner of this server can allow them"
        )
        await _send(
            ws,
            {
                "type": "error",
                "code": "pack_permissions_missing",
                "pack": missing.pack,
                "capabilities": list(missing.capabilities),
                "may_allow": may_allow,
                "message": f"the pack '{missing.pack}' cannot be used until it has all its "
                f"permissions ({', '.join(missing.capabilities)}); {remedy}",
            },
        )
        return True

    async def _activate_run_for_trigger(
        self,
        *,
        pipeline_id: str,
        workspace_path: str,
        pipeline_config: str,
        trigger_source: str,
        inputs: dict | None = None,
        invocation_context: str | None = None,
        binding_profile: str | None = None,
        max_retries: int | None = None,
        timeout_seconds: int | None = None,
        non_interactive: bool = False,
    ) -> str | None:
        """Async wrapper around `RunMonitorStore.activate_for_trigger`."""
        return await asyncio.to_thread(
            self._run_monitor.activate_for_trigger,
            pipeline_id=pipeline_id,
            workspace_path=workspace_path,
            pipeline_config=pipeline_config,
            trigger_source=trigger_source,
            inputs=inputs,
            invocation_context=invocation_context,
            binding_profile=binding_profile,
            max_retries=max_retries,
            timeout_seconds=timeout_seconds,
            non_interactive=non_interactive,
        )

    async def _handle_pipeline_scan_hitl(self, ws: ServerConnection, msg: dict) -> None:
        # REQ-PIPELINE-018 AC-002: return one descriptor per HITL node in the
        # registered pipeline. The launcher (REQ-UI-015) renders form entries
        # for descriptors with dynamic=false and surfaces dynamic descriptors
        # informationally only (AC-003).
        # Deprecated in favour of pipeline.scan_inputs; log a single warning
        # per session (including unauthenticated) and filter to source=hitl only.
        session = self._authenticated.get(ws)
        token = session.token if session is not None else ""
        if token not in self._scan_hitl_deprecated_sessions:
            self._scan_hitl_deprecated_sessions.add(token)
            _logger.warning("pipeline.scan_hitl is deprecated; use pipeline.scan_inputs instead")
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(ws, {"type": "error", "message": "Missing required field: pipeline_id"})
            return
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(ws, {"type": "error", "message": f"Pipeline not found: {pipeline_id}"})
            return
        await self._await_priming(pipeline_id)
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        # If the pipeline has a cached inputs: schema, filter to hitl-sourced entries.
        # Otherwise fall back to the legacy HITL node scan for pipelines that pre-date
        # the inputs: block (REQ-PIPELINE-035).
        cached = self._inputs_schema_cache.get(pipeline_id)
        if cached is not None:
            hitl_descriptors: list[InputDescriptor] = [d for d in cached if d.source == "hitl"]
        else:
            try:
                legacy = await asyncio.to_thread(scan_pipeline_yaml, yaml_path)
            except HitlScanError as exc:
                # A registered pipeline with malformed HITL annotations slipped
                # past the registration gate (e.g. the YAML was edited after
                # registration). Surface the structured error rather than an
                # empty list so the launcher can show a meaningful message.
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": str(exc),
                        "field": exc.field,
                    },
                )
                return
            except (FileNotFoundError, OSError, yaml.YAMLError):
                # No YAML or unreadable YAML: return an empty scan so the launcher
                # can still render its empty state without blocking the user.
                legacy = []
            hitl_descriptors = [
                InputDescriptor(
                    input_id=d.input_id,
                    label=d.label,
                    type=d.type,
                    source="hitl",
                    dynamic=d.dynamic,
                    hitl_node=d.node_id,
                )
                for d in legacy
            ]
        await _send(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": pipeline_id,
                "descriptors": [d.to_dict() for d in hitl_descriptors],
            },
        )

    async def _handle_branches_list(self, ws: ServerConnection, msg: dict) -> None:
        """Return the local git branches in a registered pipeline's workspace.

        Populates the UI launcher's branch picker for ``type: branch`` inputs.
        Resolves the workspace from the registered pipeline so the client never
        passes a filesystem path. A non-git workspace (or any git failure)
        returns an empty list rather than an error so the launcher degrades to a
        free-text field.
        """
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: pipeline_id",
                    "field": "pipeline_id",
                },
            )
            return
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Pipeline not found: {pipeline_id}",
                },
            )
            return

        branches = await asyncio.to_thread(_list_local_branches, record.workspace_path)
        await _send(
            ws,
            {
                "type": "branches.list",
                "pipeline_id": pipeline_id,
                "branches": branches,
            },
        )

    async def _handle_pipeline_scan_inputs(self, ws: ServerConnection, msg: dict) -> None:
        # Return unified descriptors for all declared inputs (both external and
        # hitl-sourced). Read from cache populated at registration; fall back to
        # a fresh YAML read when the cache is absent.
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(ws, {"type": "error", "message": "Missing required field: pipeline_id"})
            return
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(ws, {"type": "error", "message": f"Pipeline not found: {pipeline_id}"})
            return
        await self._await_priming(pipeline_id)
        yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
        cached = self._inputs_schema_cache.get(pipeline_id)
        if cached is not None:
            descriptors = cached
        else:
            try:
                descriptors = await asyncio.to_thread(scan_pipeline_inputs, yaml_path)
                descriptors = descriptors + await asyncio.to_thread(
                    scan_pipeline_context, yaml_path
                )
            except HitlScanError as exc:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": str(exc),
                        "field": exc.field,
                    },
                )
                return
            except (FileNotFoundError, OSError, yaml.YAMLError):
                descriptors = []
        # Derived fresh on every call, never memoized -- see the note on
        # _inputs_schema_cache in __init__ for why a traits cache cannot be
        # invalidated correctly.
        traits = await asyncio.to_thread(
            derive_pipeline_traits, yaml_path, Path(record.workspace_path)
        )
        await _send(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": pipeline_id,
                # AC-008: scan_inputs descriptors carry required/default; the legacy
                # scan_hitl path keeps the base to_dict() shape (unaffected).
                "descriptors": [d.to_dict(include_optionality=True) for d in descriptors],
                # Derived pipeline traits ride the pre-trigger round-trip a launcher
                # already makes. The set is additive; clients ignore what they do
                # not recognise.
                "traits": dict(traits),
            },
        )

    async def _handle_pipeline_bindings_list(self, ws: ServerConnection, msg: dict) -> None:
        """Return every binding profile available for the registered pipeline.

        REQ-PIPELINE-039 OQ-003 / AC-005: clients (e.g. the test runner)
        use this to populate a profile picker beyond the default ``mock``/
        ``default`` pair.
        """
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: pipeline_id",
                },
            )
            return
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Pipeline not found: {pipeline_id}",
                },
            )
            return
        workspace_root = Path(record.workspace_path)
        pipeline_path = pipeline_yaml_path(workspace_root, record.pipeline_config)
        # The binding file name carries the pipeline's declared id from the
        # YAML (``pipeline.id``), which is distinct from the registry's
        # ``pipeline_id`` (a generated UUID). Read the YAML to recover the
        # declared id before scanning the bindings directory. The owning pack
        # (REQ-PLATFORM-046) is the implicit pack a bare binding-profile
        # reference resolves against, mirroring the engine's own resolution.
        declared_pipeline_id = await asyncio.to_thread(_read_pipeline_yaml_id, pipeline_path)
        own_pack = await asyncio.to_thread(pack_of_pipeline_path, workspace_root, pipeline_path)
        try:
            profiles = await asyncio.to_thread(
                _scan_binding_profiles,
                workspace_root,
                declared_pipeline_id or pipeline_id,
                own_pack,
            )
        except OSError:
            profiles = []
        await _send(
            ws,
            {
                "type": "pipeline.bindings.list",
                "pipeline_id": pipeline_id,
                "profiles": profiles,
            },
        )

    async def _handle_list(self, ws: ServerConnection, msg: dict) -> None:
        session = self._authenticated.get(ws)
        project_id = msg.get("project_id")
        # REQ-PIPELINE-107 bug-013: an optional `name` narrows the listing to
        # the pipelines with that name before the per-pipeline visibility and
        # YAML reads, so resolving one pipeline by name (`artalized run`)
        # does not pay for the whole registry under load.
        name_filter = msg.get("name")
        if name_filter is not None and not isinstance(name_filter, str):
            await _send(ws, {"type": "error", "message": "name must be a string"})
            return

        def _named(records: list) -> list:
            if name_filter is None:
                return records
            return [r for r in records if Path(r.pipeline_config).stem == name_filter]

        if project_id:
            try:
                project = self._project_registry.get(project_id)
            except KeyError:
                await _send(ws, {"type": "error", "message": f"Project not found: {project_id}"})
                return
            denial = await self._authorize_project_visibility(ws, session, project.id)
            if denial is not None:
                await _send(ws, denial)
                return
            pipelines = _named(self._registry.list_by_workspace(project.workspace_path))
        else:
            # No target project named: filter the aggregate list to pipelines
            # belonging to a project the caller may see (AC-002/AC-004),
            # mirroring list_projects' filtering behaviour.
            pipelines = await self._filter_pipelines_by_project_visibility(
                ws, session, _named(self._registry.list())
            )
        await _send(
            ws,
            {
                "type": "pipelines_list",
                "pipelines": await self._pipeline_payloads(
                    pipelines, include_catalog=msg.get("catalog") is True
                ),
            },
        )

    async def _pipeline_payloads(
        self, pipelines: list, *, include_catalog: bool = False
    ) -> list[dict]:
        """The `pipelines_list` entry of each registration, YAML-derived facts included.

        REQ-PIPELINE-016 AC-002: surface the user_invocable flag per pipeline.
        The flag lives in the pipeline YAML, not the SQLite record, so resolve
        it lazily here -- mirrors read_auto_start.
        Resolved rather than joined: a first-party pack's pipeline YAML lives in
        the platform pack source, not the workspace, so a plain join reads
        nothing and every such pipeline would lose its pack badge and report
        itself invocable by default (REQ-PLATFORM-031).

        REQ-CLI-032: a request with `catalog: true` also gets, per entry, the
        purpose, trigger keywords, external inputs and gate flag the generated
        assistant skill lists, so a client reads the whole catalog with this one
        message. Regeneration of the skill file builds its catalog from this same
        payload. They cost a full parse of every pipeline file, so the plain
        listing leaves them out.
        """
        with listing_resolution_scope(), remembered_pack_roots_scope():
            return await self._pipeline_payloads_in_scope(pipelines, include_catalog)

    async def _pipeline_payloads_in_scope(
        self, pipelines: list, include_catalog: bool
    ) -> list[dict]:
        """Build the entries inside the request's key scope; every resolution runs off the loop."""
        yaml_paths = await asyncio.to_thread(self._resolve_yaml_paths, pipelines)
        resolvers = {
            workspace: await asyncio.to_thread(self._subpipeline_resolver, workspace)
            for workspace in dict.fromkeys(p.workspace_path for p in pipelines)
            if include_catalog
        }
        (
            invocable_flags,
            pack_values,
            declared_binding_profiles,
            provenance_values,
            launch_metadata,
            catalog_facts,
        ) = await asyncio.gather(
            asyncio.gather(*(asyncio.to_thread(read_user_invocable, yp) for yp in yaml_paths)),
            asyncio.gather(*(asyncio.to_thread(read_pack, yp) for yp in yaml_paths)),
            asyncio.gather(
                *(asyncio.to_thread(read_declared_binding_profile, yp) for yp in yaml_paths)
            ),
            asyncio.gather(
                *(
                    asyncio.to_thread(_pipeline_provenance, p.workspace_path, p.pipeline_config)
                    for p in pipelines
                )
            ),
            asyncio.gather(
                *(
                    asyncio.to_thread(read_launch_metadata, yp)
                    for yp in yaml_paths
                    if include_catalog
                )
            ),
            asyncio.gather(
                *(
                    asyncio.to_thread(read_catalog_facts, yp, resolvers[p.workspace_path])
                    for p, yp in zip(pipelines, yaml_paths)
                    if include_catalog
                )
            ),
        )
        no_metadata: list = [None] * len(pipelines)
        probe_flags = await asyncio.gather(
            *(
                asyncio.to_thread(declares_state_probe, yp, Path(p.workspace_path))
                for p, yp in zip(pipelines, yaml_paths)
            )
        )
        registrations = await asyncio.to_thread(
            lambda: [self._registration_resolution(p) for p in pipelines]
        )
        return [
            _pipeline_to_dict(
                p,
                registration={"state": reg_state, "message": reg_message},
                declares_probe=probe_flag,
                user_invocable=flag,
                pack=pack,
                declared_binding_profile=declared_profile,
                provenance=provenance,
                launch_metadata=metadata,
                catalog_facts=facts,
            )
            for (
                p,
                (reg_state, reg_message, _),
                probe_flag,
                flag,
                pack,
                declared_profile,
                provenance,
                metadata,
                facts,
            ) in zip(
                pipelines,
                registrations,
                probe_flags,
                invocable_flags,
                pack_values,
                declared_binding_profiles,
                provenance_values,
                launch_metadata if include_catalog else no_metadata,
                catalog_facts if include_catalog else no_metadata,
            )
        ]

    @staticmethod
    def _resolve_yaml_paths(pipelines: list) -> list[Path]:
        return [pipeline_yaml_path(p.workspace_path, p.pipeline_config) for p in pipelines]

    def _subpipeline_resolver(self, workspace_path: str) -> Callable[[str], Path | None]:
        """Resolve a `pipeline:` node reference to the YAML of the workspace's registration.

        A reference is a registered pipeline's bare name or its `<pack>:<name>` address.
        """
        by_reference: dict[str, Path] = {}
        for record in self._registry.list_by_workspace(workspace_path):
            name = Path(record.pipeline_config).stem
            yaml_path = pipeline_yaml_path(record.workspace_path, record.pipeline_config)
            by_reference.setdefault(name, yaml_path)
            by_reference.setdefault(pipeline_reference(name, record.pipeline_config), yaml_path)
        return by_reference.get

    async def _regenerate_agent_skill(self, workspace_path: str) -> None:
        """Rewrite the project's assistant skills from its live catalog (REQ-CLI-032, REQ-CLI-035).

        The launch skill is always written; the supervision skill beside it is written only while
        the catalog carries the supervision pipeline and removed again when it leaves.

        Called after every change to a project's registered pipelines. The file is a
        second copy of the catalog, so a failure here is logged and never fails the
        change that triggered it: `artalized doctor` reports a copy that fell behind.
        """
        try:
            records = await asyncio.to_thread(self._registry.list_by_workspace, workspace_path)
            catalog = catalog_from_pipelines(
                await self._pipeline_payloads(records, include_catalog=True)
            )
            project = await asyncio.to_thread(self._project_for_workspace, workspace_path)
            root = Path(workspace_path)
            destination = skill_path(root)
            if not root.is_dir():
                return
            await asyncio.to_thread(write_skill, root, render_skill(catalog))
            supervision = await asyncio.to_thread(
                write_supervision_skill, root, render_supervision_skill(catalog)
            )
            if project is not None and project.ignore_mode != IgnoreMode.TRACKED.value:
                excluded = [destination, *([supervision_skill_path(root)] if supervision else [])]
                for generated in excluded:
                    await asyncio.to_thread(
                        ensure_path_excluded, root, generated.relative_to(root).as_posix()
                    )
        except (OSError, GitExcludeError):
            _logger.exception("agent skill regeneration failed for %s", workspace_path)

    def _project_for_workspace(self, workspace_path: str) -> Project | None:
        return next(
            (
                project
                for project in self._project_registry.list()
                if project.workspace_path == workspace_path
            ),
            None,
        )

    def _list_resolvable_packs_with_registration_state(self, workspace: str) -> list[dict]:
        """Resolvable packs, each enriched with its registration facts.

        `pipelines_shipped` (filesystem) and `pipelines_registered` (SQLite,
        distinct live configs only -- a retired registration does not count,
        and `register_pipeline` is not idempotent so rows must be
        deduplicated by config) are combined into a `state` the client can
        render directly. Both reads are blocking, so the whole per-pack loop
        runs under one `asyncio.to_thread` hop rather than one per pack.
        """
        workspace_root = Path(workspace)
        enriched: list[dict] = []
        for entry in list_resolvable_packs(workspace_root):
            pack_name = entry["name"]
            pipelines_shipped = count_shipped_pipelines(workspace_root, pack_name)
            registered_configs = {
                record.pipeline_config
                for record in self._registry.list_by_config_prefix(
                    workspace, pack_pipeline_config_prefix(pack_name)
                )
                if not record.retired
            }
            pipelines_registered = len(registered_configs)
            enriched.append(
                {
                    **entry,
                    "pipelines_shipped": pipelines_shipped,
                    "pipelines_registered": pipelines_registered,
                    "state": _pack_registration_state(pipelines_shipped, pipelines_registered),
                    **pack_permission_state(workspace_root, pack_name, self._run_monitor.db_path),
                }
            )
        return enriched

    async def _handle_list_installed_packs(self, ws: ServerConnection, msg: dict) -> None:
        """List every pack the workspace can use, installed or platform-resolved.

        A first-party pack is never installed into a workspace
        (REQ-PLATFORM-031) yet contributes pipelines, nodes and capabilities to
        it exactly as an installed pack does, so omitting it would report a
        project whose packs plainly work as having none. Each entry also
        carries its per-workspace registration facts (`pipelines_shipped`,
        `pipelines_registered`, `state`) so a resolvable-but-unregistered pack
        is reported distinctly from a registered one.
        """
        workspace = msg.get("workspace")
        if not workspace:
            await _send(ws, {"type": "error", "message": "Missing required field: workspace"})
            return
        await self._reconcile_generated_packs(workspace)
        packs = await asyncio.to_thread(
            self._list_resolvable_packs_with_registration_state, workspace
        )
        await _send(ws, {"type": "installed_packs_list", "packs": packs})

    async def _pack_pipeline_readiness(
        self, workspace_path: str | Path, pack_names: list[str]
    ) -> list[dict]:
        """Per-pipeline startup readiness of every pipeline *pack_names* ship (AC 3).

        One worker-thread call covers all the packs: validation is file-system
        bound and each pipeline is checked by the engine's own startup validator,
        so the answer is exactly what a run of it would meet.
        """

        def collect() -> list[dict]:
            # Every pipeline's startup validation resolves the generated pack's script files;
            # one key serves them all. The answer is a report, not a run, so the memo applies.
            with listing_resolution_scope():
                entries = [
                    entry
                    for pack in pack_names
                    for entry in pipeline_readiness(Path(workspace_path), pack)
                ]
            return [entry.to_dict() for entry in entries]

        return await asyncio.to_thread(collect)

    async def _handle_packs_readiness(self, ws: ServerConnection, msg: dict) -> None:
        """Report per-pipeline startup readiness for a project's packs.

        Lets a client show which pipelines would be refused after a reload,
        not only in the reply to the install that first reported it. With no
        `pack` it covers every pack the workspace resolves (installed or
        platform-resolved); an unknown `pack` is an error naming it.
        """
        project_id = msg.get("project_id")
        pack = msg.get("pack")
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        if pack is not None and (not isinstance(pack, str) or not pack):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "pack must be a non-empty pack name string",
                    "field": "pack",
                },
            )
            return
        try:
            project = await asyncio.to_thread(self._project_registry.get, project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id}",
                    "field": "project_id",
                },
            )
            return
        resolvable = await asyncio.to_thread(list_resolvable_packs, Path(project.workspace_path))
        resolvable_names = [entry["name"] for entry in resolvable]
        if pack is not None and pack not in resolvable_names:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Unknown pack: {pack}",
                    "field": "pack",
                },
            )
            return
        readiness = await self._pack_pipeline_readiness(
            project.workspace_path, [pack] if pack is not None else resolvable_names
        )
        await _send(
            ws,
            {
                "type": "pack_readiness",
                "project_id": project.id,
                "pipeline_readiness": readiness,
            },
        )

    async def _handle_list_available_packs(self, ws: ServerConnection, msg: dict) -> None:
        packs = await asyncio.to_thread(list_available_packs, self._artalized_root)
        await _send(ws, {"type": "available_packs_list", "packs": packs})

    async def _handle_list_contracts(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-068 AC-001: list the contracts deployed in a workspace.

        Populates the pipeline editor's contract-bound Contract field dropdown
        from `.artalized/contracts/*.json` -- the flat, workspace-global namespace
        every installed pack's contracts are deployed into (REQ-PIPELINE-039).
        """
        workspace = msg.get("workspace")
        if not workspace:
            await _send(ws, {"type": "error", "message": "Missing required field: workspace"})
            return
        contracts = await asyncio.to_thread(list_workspace_contracts, Path(workspace))
        await _send(ws, {"type": "contracts_list", "contracts": contracts})

    def _maybe_auto_provision_dev_workspace(self) -> None:
        """Register the dev workspace project and pipelines if not already registered.

        Called lazily on the first list_projects request so demo/setup.sh has
        already deployed workspace files before this runs. Idempotent: no-op when
        a project already exists for the workspace path, or when no dev workspace
        is configured / the workspace directory does not yet exist on disk.
        """
        workspace = self._dev_workspace_path
        if workspace is None or not workspace.is_dir():
            return

        if self._project_registry.get_by_workspace_path(str(workspace)) is not None:
            return

        try:
            self._project_registry.register("Artalized Demo", str(workspace))
        except ProjectCollisionError:
            # Concurrent list_projects call beat us to registration; nothing to do.
            return

        artalized_dir = config_root(workspace)
        if not artalized_dir.is_dir():
            return

        registered_configs = {
            r.pipeline_config for r in self._registry.list_by_workspace(str(workspace))
        }

        def _register_if_new(config: str) -> None:
            if config not in registered_configs:
                record = self._registry.register(str(workspace), config)
                registered_configs.add(config)
                self._arm_declared_schedule_if_valid(
                    record.id, pipeline_yaml_path(workspace, config)
                )

        pipelines_dir = artalized_dir / "pipelines"
        if pipelines_dir.is_dir():
            for yaml_path in sorted(pipelines_dir.glob("*.yaml")):
                _register_if_new(f".artalized/pipelines/{yaml_path.name}")

        # Every pack the workspace can use, not just the ones installed into it:
        # a first-party pack is never installed, so walking only the workspace's
        # authored and fetched directories would silently drop the dev
        # shortcut's platform-resolved coverage (REQ-PLATFORM-031).
        for pack_name in list_resolvable_pack_names(workspace):
            for config in list_pack_pipeline_configs(workspace, pack_name):
                _register_if_new(config)

        _logger.info("Auto-provisioned dev workspace: %s", workspace)

    async def _handle_list_projects(self, ws: ServerConnection, msg: dict) -> None:
        await asyncio.to_thread(self._maybe_auto_provision_dev_workspace)
        session = self._request_session(ws)
        projects = await asyncio.to_thread(self._project_registry.list)
        # Per-project visibility allowlist (AC-001/AC-002): a project with no
        # allowlist_entries rows is open to all; a restricted project is
        # simply omitted from a non-allowlisted caller's list rather than
        # failing the whole request, since list_projects names no single
        # target project.
        visible_projects = []
        for project in projects:
            if await self._is_project_visible(ws, session, project.id):
                visible_projects.append(project)
        pipelines = await asyncio.to_thread(self._registry.list)
        is_owner = self._is_owner_person(ws, session)
        await _send(
            ws,
            {
                "type": "projects_list",
                "projects": [
                    _project_to_dict(p, pipelines, self._project_registry.home_workspace, is_owner)
                    for p in visible_projects
                ],
            },
        )

    async def _handle_add_project(self, ws: ServerConnection, msg: dict) -> None:
        # Adding a project installs packs, and installing a pack registers the
        # pipelines it ships -- so this verb creates pipeline records and is
        # gated by the registration policy exactly like `register_pipeline`.
        # Evaluated first, so a refused caller leaves no project row, no deployed
        # pack and no changed config root behind.
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return

        name = msg.get("name")
        workspace_raw = msg.get("workspace_path")
        packs = msg.get("packs") or []

        existing_projects = await asyncio.to_thread(self._project_registry.list)
        validation_error = _validate_add_project_payload(
            name,
            workspace_raw,
            packs,
            msg.get("ignore_mode"),
            msg.get("config_root"),
            [project.config_root for project in existing_projects],
        )
        if validation_error is not None:
            await _send(ws, validation_error)
            return
        requested_root = msg.get("config_root")
        config_root_path = (
            str(Path(requested_root).expanduser())
            if requested_root
            else str(default_config_root(workspace_raw))
        )
        external_root = is_external(workspace_raw, config_root_path)
        if msg.get("ignore_mode") is None and external_root:
            ignore_mode = IgnoreMode.EXTERNAL
        else:
            ignore_mode = parse_ignore_mode(msg.get("ignore_mode"))
        bind_config_root(workspace_raw, config_root_path)

        workspace_path = Path(workspace_raw)
        # REQ-PACK-022: a workspace that contains the personal pack source would put
        # the personal packs inside that project's writable sandbox bind.
        try:
            validate_personal_packs((workspace_path,))
        except PackResolutionError as exc:
            unbind_config_root(workspace_raw)
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "personal_pack_source_inside_workspace",
                    "field": "workspace_path",
                    "message": str(exc),
                },
            )
            return
        # Pre-check collisions so an in-use name or path fails fast without
        # ever touching the workspace on disk. The store still enforces
        # uniqueness as a source of truth if a race slips through.
        collision_error = await asyncio.to_thread(
            _check_project_collisions,
            self._project_registry,
            name,
            workspace_raw,
        )
        if collision_error is not None:
            unbind_config_root(workspace_raw)
            await _send(ws, collision_error)
            return

        inspection = await asyncio.to_thread(inspect_artalized_config, workspace_path)
        if inspection.state in (ConfigState.CORRUPT, ConfigState.OUTDATED):
            unbind_config_root(workspace_raw)
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_config",
                    "kind": inspection.state.value,
                    "details": inspection.details or "",
                    "workspace_path": workspace_raw,
                    "message": (
                        f"Workspace has an invalid Artalized configuration "
                        f"({inspection.state.value}): {inspection.details or 'unknown reason'}"
                    ),
                },
            )
            return

        if inspection.state in (ConfigState.MISSING, ConfigState.UNDEPLOYED):
            branch = "init"
        elif inspection.state == ConfigState.VALID:
            branch = "register"
        else:
            # CORRUPT and OUTDATED are handled by the early return above; any
            # other value signals a new ConfigState variant that was added
            # without routing here. Fail loudly rather than silently misroute.
            raise AssertionError(
                f"Unhandled ConfigState in add_project dispatch: {inspection.state!r}"
            )
        warnings: list[str] = []
        try:
            if branch == "init":
                await self._deploy_new_workspace(workspace_path)
            installed_packs = await self._install_packs(workspace_path, packs)
            if ignore_mode is IgnoreMode.LOCAL_EXCLUDE:
                await asyncio.to_thread(self._deployer.ensure_local_exclude, workspace_path)
                tracked_files = await asyncio.to_thread(
                    self._deployer.tracked_artalized_files, workspace_path
                )
                if tracked_files:
                    warnings.append(
                        f".artalized/ is already tracked by git ({len(tracked_files)} files); "
                        "the local exclude entry has no effect on tracked files. "
                        "Run `git rm -r --cached .artalized` to untrack them."
                    )
        except DeployerError as exc:
            unbind_config_root(workspace_raw)
            await _send(ws, {"type": "error", "message": str(exc)})
            return

        # Capture the registering user as the project owner so the UI can
        # gate write-access on the agent thread (REQ-UI-013 owner-only rule).
        owner_id = registrant.subject
        try:
            project = await asyncio.to_thread(
                self._project_registry.register,
                name,
                workspace_raw,
                owner_id,
                ignore_mode.value,
                config_root_path,
            )
        except ProjectCollisionError as exc:
            unbind_config_root(workspace_raw)
            # Late race: pre-check passed but another caller claimed the name
            # or path during workspace setup. Surface the field so the client
            # can retry with different input.
            #
            # Note: on the init branch, the workspace has already been
            # initialized (git + base_deploy + install_packs) before this
            # point, so `.artalized/` and `.git/` remain on disk with no
            # project row. A retry at the same path will take the register
            # branch (since `.artalized/` is now VALID) and succeed. This is
            # acceptable under REQ-SERVER-001's trusted-local single-user
            # semantics — the race window is effectively empty in practice.
            await _send(ws, _collision_error_payload(exc))
            return

        # Installing a pack registers the pipelines it ships. This runs after the
        # project row exists so a workspace that failed to register never leaves
        # pipeline registrations behind pointing at it. The operator's personal
        # packs are registered here too (REQ-PACK-022): they were installed by no
        # one, so they are reconciled alongside what this call installed. So are
        # the packs the repository authors under its own `.artalized/packs/`
        # (REQ-BUG-018): they are part of the project, so registering it is enough.
        personal_names = await asyncio.to_thread(list_usable_personal_pack_names)
        authored_names = await asyncio.to_thread(
            list_authored_pack_names, Path(project.workspace_path)
        )
        reconciled_packs = list(dict.fromkeys([*installed_packs, *personal_names, *authored_names]))
        registered_count, pipeline_errors = await self._reconcile_pack_pipelines(
            project.workspace_path,
            reconciled_packs,
            registrant=registrant,
        )
        pipeline_errors = [
            *pipeline_errors,
            *await self._reconcile_generated_packs(project.workspace_path, registrant=registrant),
        ]
        readiness = await self._pack_pipeline_readiness(project.workspace_path, reconciled_packs)

        await _send(
            ws,
            {
                "type": "project_added",
                "id": project.id,
                "name": project.name,
                "workspace_path": project.workspace_path,
                "home": False,
                "branch": branch,
                "ignore_mode": project.ignore_mode,
                "config_root": project.config_root,
                "warnings": warnings,
                "packs_installed": list(installed_packs),
                "pipelines_registered": registered_count,
                # Per-pipeline install failures. Reported on the reply rather than
                # only logged so they reach whoever asked for the install; the
                # remaining pipelines of the same pack are registered regardless.
                "pipeline_errors": [error.to_dict() for error in pipeline_errors],
                "pipeline_readiness": readiness,
                "pack_permissions": await self._pack_permission_states(
                    project.workspace_path, installed_packs
                ),
            },
        )

    async def _handle_rename_project(self, ws: ServerConnection, msg: dict) -> None:
        """Rename an existing project, leaving every other field unchanged.

        Owner-only (REQ-UI-075 AC-004): unlike `add_project`, this mutates a
        project that already exists rather than registering a new one, so it
        is gated by `_require_owner` -- the same primitive 19 other
        owner-only handlers use -- rather than by the registration-policy
        gate (`_resolve_registrant`), which answers a different question
        ("who may register new pipelines/projects").
        """
        if await self._require_owner(ws) is None:
            return

        project_id = msg.get("project_id")
        name = msg.get("name")
        validation_error = _validate_rename_project_payload(project_id, name)
        if validation_error is not None:
            await _send(ws, validation_error)
            return

        if await self._reject_home_project_mutation(ws, project_id, "renamed"):
            return

        try:
            project = await asyncio.to_thread(self._project_registry.rename, project_id, name)
        except ProjectNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No project with id {project_id!r}",
                    "field": "project_id",
                },
            )
            return
        except ProjectCollisionError as exc:
            # AC-003: surfaced as the same field-level shape `add_project`
            # uses, so the client renders it inline rather than generically.
            await _send(ws, _collision_error_payload(exc))
            return

        pipelines = await asyncio.to_thread(self._registry.list)
        await _send(
            ws,
            {
                "type": "project_renamed",
                # Only the workspace owner gets this far.
                **_project_to_dict(
                    project, pipelines, self._project_registry.home_workspace, is_owner=True
                ),
            },
        )

    async def _handle_remove_project(self, ws: ServerConnection, msg: dict) -> None:
        """Deregister a project, leaving its workspace directory on disk alone.

        REQ-UI-076. Owner-only for the same reason `rename_project` is: this
        mutates a project that already exists, and deregistration revokes every
        allowlisted participant's reach into the workspace, so it is platform
        governance rather than a registration (`_resolve_registrant`) decision.

        Removal is refused while any run in the project is still in flight
        (AC-004), so a deregistration can never pull the registration out from
        under an executing pipeline.
        """
        if await self._require_owner(ws) is None:
            return

        project_id = msg.get("project_id")
        validation_error = _validate_remove_project_payload(project_id)
        if validation_error is not None:
            await _send(ws, validation_error)
            return

        if await self._reject_home_project_mutation(ws, project_id, "removed"):
            return

        blocking_runs = await asyncio.to_thread(
            self._run_monitor.list_non_terminal_runs_for_project, project_id
        )
        if blocking_runs:
            await _send(ws, _runs_in_flight_error_payload(blocking_runs))
            return

        try:
            removal = await asyncio.to_thread(self._project_registry.remove, project_id)
        except ProjectNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No project with id {project_id!r}",
                    "field": "project_id",
                },
            )
            return

        # A deleted registration must stop firing. Same call the retire path
        # makes; without it the scheduler keeps a cron entry for a pipeline row
        # that no longer exists.
        if self._on_unregister_schedule is not None:
            for pipeline_id in removal.pipeline_ids:
                self._on_unregister_schedule(pipeline_id)

        await _send(
            ws,
            {
                "type": "project_removed",
                "id": removal.project.id,
                "name": removal.project.name,
                "workspace_path": removal.project.workspace_path,
                # AC-002: report what was cleared, so the client can state the
                # outcome rather than merely confirm success.
                "pipelines_removed": len(removal.pipeline_ids),
                "allowlist_entries_removed": removal.allowlist_entries,
            },
        )

    async def _reject_home_project_mutation(
        self, ws: ServerConnection, project_id: str, action: str
    ) -> bool:
        """Send `home_project_immutable` and return True when `project_id` is the home project.

        An unknown id is left to the caller's own `not_found` reply.
        """
        try:
            await asyncio.to_thread(self._project_registry.ensure_mutable, project_id, action)
        except ProjectNotFoundError:
            return False
        except HomeProjectImmutableError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "home_project_immutable",
                    "field": "project_id",
                    "message": str(exc),
                },
            )
            return True
        return False

    async def _deploy_new_workspace(self, workspace_path: Path) -> None:
        """Git-initialise (when not already a repository) and base-deploy a workspace."""
        if not await asyncio.to_thread(self._deployer.is_git_repo, workspace_path):
            await asyncio.to_thread(self._deployer.git_init, workspace_path)
        await asyncio.to_thread(self._deployer.base_deploy, workspace_path)

    async def _ensure_home_workspace(self) -> None:
        """Create and deploy the home workspace on first use; a no-op once it exists.

        The home project is listed from server start but its directory is only
        created here, through the same deploy path `add_project` uses for a new
        workspace. A failed deploy removes the directory it created, so the next
        call starts the first-use path again instead of finding a half-built one.
        """
        workspace_path = Path(self._project_registry.home_workspace)
        async with self._home_workspace_lock:
            if workspace_path.exists():
                return
            await asyncio.to_thread(workspace_path.mkdir, parents=True)
            try:
                await self._deploy_new_workspace(workspace_path)
            except BaseException:
                await asyncio.to_thread(shutil.rmtree, workspace_path, True)
                raise

    async def _install_packs(self, workspace_path: Path, packs: list[str]) -> list[str]:
        """Install the named packs plus any declared dependency not yet present.

        REQ-PLATFORM-020 AC-002: the declared-dependency pass runs after the
        explicit selection and is a no-op when the workspace declares none.
        Returns the names of every pack the two passes installed, each name
        reported at most once -- a pack that is both explicitly named and
        already declared is reported by both passes, and the caller (its
        `packs_installed` payload plus the reconcile pass keyed off it) wants
        one entry per pack, not one per pass.
        """
        installed = await asyncio.to_thread(
            self._deployer.install_packs, workspace_path, list(packs)
        )
        installed += await asyncio.to_thread(self._deployer.install_declared_packs, workspace_path)
        deduplicated: list[str] = []
        seen: set[str] = set()
        for name in installed:
            if name not in seen:
                seen.add(name)
                deduplicated.append(name)
        return deduplicated

    async def _handle_install_packs(self, ws: ServerConnection, msg: dict) -> None:
        """Install packs into an already-registered project.

        `add_project` installs the packs a project starts with; this verb is how
        a pack is added to, or upgraded in, a project that already exists.
        Installing here registers the pipelines each pack ships exactly as it
        does at project creation, and re-installing an already-present pack
        reconciles its registrations against what the new version ships.
        """
        project_id = msg.get("project_id")
        packs = msg.get("packs") or []
        # Installing a pack registers the pipelines it ships, so this verb is
        # gated by the registration policy exactly like `register_pipeline`,
        # before any pack reaches the workspace.
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        if not isinstance(packs, list) or not all(
            isinstance(entry, str) and entry for entry in packs
        ):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "packs must be a list of non-empty pack name strings",
                    "field": "packs",
                },
            )
            return
        try:
            project = await asyncio.to_thread(self._project_registry.get, project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id}",
                    "field": "project_id",
                },
            )
            return

        workspace_path = Path(project.workspace_path)
        try:
            if self._project_registry.is_home_project(project):
                await self._ensure_home_workspace()
            installed_packs = await self._install_packs(workspace_path, packs)
        except DeployerError as exc:
            await _send(ws, {"type": "error", "message": str(exc)})
            return

        registered_count, pipeline_errors = await self._reconcile_pack_pipelines(
            project.workspace_path,
            installed_packs,
            registrant=registrant,
        )
        pipeline_errors = [
            *pipeline_errors,
            *await self._reconcile_generated_packs(project.workspace_path, registrant=registrant),
        ]
        readiness = await self._pack_pipeline_readiness(project.workspace_path, installed_packs)
        await _send(
            ws,
            {
                "type": "packs_installed",
                "project_id": project.id,
                "packs_installed": list(installed_packs),
                "pipelines_registered": registered_count,
                "pipeline_errors": [error.to_dict() for error in pipeline_errors],
                "pipeline_readiness": readiness,
                "pack_permissions": await self._pack_permission_states(
                    project.workspace_path, installed_packs
                ),
            },
        )

    async def _resolve_pack_registration_project(self, ws: ServerConnection, msg: dict):
        """Return `(registrant, project)` for a pack registration request, or None after refusing.

        The registration policy, the `project_id` field and the project lookup are
        checked exactly as `install_packs` checks them, before anything is touched.
        """
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return None
        project_id = msg.get("project_id")
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return None
        try:
            project = await asyncio.to_thread(self._project_registry.get, project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id}",
                    "field": "project_id",
                },
            )
            return None
        return registrant, project

    async def _handle_register_pack(self, ws: ServerConnection, msg: dict) -> None:
        """Register a project's packs in the background and acknowledge at once (REQ-CLI-038).

        Registration walks every pipeline a pack ships and can outlast any client
        timeout, so the reply is only `pack_registration_accepted` carrying a
        registration id; the work continues after it, and
        `pack_registration_status` reports its progress and outcome by that id.
        A pack declared from a git checkout is pinned to the checkout's HEAD once
        it registers cleanly. `expected_ref`, when given, asserts the commit the
        checkout is at: a mismatch, or a checkout with uncommitted changes to
        tracked files, is refused before anything registers.
        """
        resolved = await self._resolve_pack_registration_project(ws, msg)
        if resolved is None:
            return
        registrant, project = resolved
        packs = msg.get("packs") or []
        expected_ref = msg.get("expected_ref")
        if not isinstance(packs, list) or not all(
            isinstance(entry, str) and entry for entry in packs
        ):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "packs must be a list of non-empty pack name strings",
                    "field": "packs",
                },
            )
            return
        if expected_ref is not None and not (isinstance(expected_ref, str) and expected_ref):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "expected_ref must be a commit SHA",
                    "field": "expected_ref",
                },
            )
            return
        workspace_path = Path(project.workspace_path)
        checked = [
            referenced
            for referenced in referenced_packs(workspace_path)
            if not packs or referenced.name in packs
        ]
        try:
            with self._pack_registrations.claim(project.id, packs) as registration:
                await asyncio.to_thread(
                    self._refuse_mismatched_checkouts, workspace_path, checked, expected_ref
                )
        except PackRegistrationRefusal as exc:
            await _send(ws, {"type": "error", "code": exc.code, "message": str(exc)})
            return
        self._start_pack_registration(registration, project, registrant)
        await _send(
            ws,
            {
                "type": "pack_registration_accepted",
                "registration_id": registration.registration_id,
                "project_id": project.id,
            },
        )

    @staticmethod
    def _refuse_mismatched_checkouts(
        workspace_path: Path, checked: list, expected_ref: str | None
    ) -> None:
        for referenced in checked:
            checkout = referenced_pack_checkout(workspace_path, referenced)
            refuse_dirty_checkout(referenced, checkout)
            if expected_ref is not None:
                refuse_unexpected_commit(referenced, checkout, expected_ref)

    async def _handle_deploy_pack(self, ws: ServerConnection, msg: dict) -> None:
        """Move a pack's declared checkout to a commit, then register and pin it (REQ-CLI-038).

        Refused while any run of the project is pending, running or paused: the
        server reads pack YAML live from the declared checkout, so moving it under
        a running pipeline would change that run's inputs. Never commits or pushes
        in the workspace repository; recording the new ref in the repository-tracked
        declaration is a separate reviewed change.
        """
        resolved = await self._resolve_pack_registration_project(ws, msg)
        if resolved is None:
            return
        registrant, project = resolved
        pack_name = msg.get("pack")
        commit = msg.get("ref")
        if not (isinstance(pack_name, str) and pack_name and isinstance(commit, str) and commit):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "pack and ref must be non-empty strings",
                    "field": "ref" if isinstance(pack_name, str) and pack_name else "pack",
                },
            )
            return
        workspace_path = Path(project.workspace_path)
        referenced = next(
            (entry for entry in referenced_packs(workspace_path) if entry.name == pack_name), None
        )
        if referenced is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "field": "pack",
                    "message": (
                        f"Pack '{pack_name}' is not declared from a git checkout in this "
                        "project's dependencies.json; deploy moves a declared checkout"
                    ),
                },
            )
            return
        active = await asyncio.to_thread(
            self._run_monitor.list_non_terminal_runs_for_project, project.id
        )
        if active:
            listing = ", ".join(f"{run['id']} ({run['status']})" for run in active)
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "runs_active",
                    "message": (
                        f"Refusing to deploy: run(s) {listing} of this project are pending, "
                        "running or paused, and the server reads pack YAML live from the "
                        "checkout. Wait for them to finish or cancel them, then retry."
                    ),
                },
            )
            return
        checkout = referenced_pack_checkout(workspace_path, referenced)
        try:
            with self._pack_registrations.claim(project.id, [pack_name]) as registration:
                await asyncio.to_thread(refuse_dirty_checkout, referenced, checkout)
                registration.moved = await asyncio.to_thread(move_checkout, checkout, commit)
        except PackRegistrationRefusal as exc:
            await _send(ws, {"type": "error", "code": exc.code, "message": str(exc)})
            return
        self._start_pack_registration(registration, project, registrant)
        await _send(
            ws,
            {
                "type": "pack_registration_accepted",
                "registration_id": registration.registration_id,
                "project_id": project.id,
            },
        )

    async def _handle_pack_registration_status(self, ws: ServerConnection, msg: dict) -> None:
        """Report a background pack registration's progress and outcome by its id."""
        registration = self._pack_registrations.get(str(msg.get("registration_id") or ""))
        if registration is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "field": "registration_id",
                    "message": f"Unknown registration: {msg.get('registration_id')}",
                },
            )
            return
        await _send(ws, registration.to_dict())

    def _start_pack_registration(
        self, registration: PackRegistration, project, registrant: _Registrant
    ) -> None:
        task = asyncio.create_task(self._run_pack_registration(registration, project, registrant))
        self._pack_registration_tasks.add(task)
        task.add_done_callback(self._pack_registration_tasks.discard)

    async def _run_pack_registration(
        self, registration: PackRegistration, project, registrant: _Registrant
    ) -> None:
        """Install and reconcile the packs, then pin each clean checkout pack; record the outcome."""
        workspace_path = Path(project.workspace_path)
        try:
            if self._project_registry.is_home_project(project):
                await self._ensure_home_workspace()
            installed_packs = await self._install_packs(workspace_path, registration.packs)
            registered_count, pipeline_errors = await self._reconcile_pack_pipelines(
                project.workspace_path,
                installed_packs,
                registrant=registrant,
                on_pipeline_registered=registration.pipelines.append,
            )
            pipeline_errors = [
                *pipeline_errors,
                *await self._reconcile_generated_packs(
                    project.workspace_path, registrant=registrant
                ),
            ]
            registration.pipelines_registered = registered_count
            registration.pipeline_errors = [error.to_dict() for error in pipeline_errors]
            failed_packs = {error.pack for error in pipeline_errors}
            for referenced in referenced_packs(workspace_path):
                if referenced.name not in installed_packs and referenced.name not in (
                    registration.packs
                ):
                    continue
                pinned = await asyncio.to_thread(
                    pin_to_checkout_head, workspace_path, referenced, failed_packs
                )
                if pinned is not None:
                    registration.pinned.append(pinned)
            registration.state = "failed" if pipeline_errors else "succeeded"
        except Exception as exc:  # noqa: BLE001 -- recorded for the client that follows the status
            _logger.exception("pack registration %s failed", registration.registration_id)
            registration.error = str(exc) or type(exc).__name__
            registration.state = "failed"

    async def _handle_install_third_party_pack(self, ws: ServerConnection, msg: dict) -> None:
        """Declare a third-party pack origin and install it (REQ-FEATURE-001 AC-003/AC-004).

        Writes the origin to `.artalized/dependencies.json` first, then installs
        exactly the way `install_packs` installs any other declared-but-missing
        pack: through `install_declared_packs`, which fetches and verifies every
        declared origin before anything is deployed. A failed install rolls the
        speculative declaration back, so a workspace never ends up with a
        third-party entry that has never successfully installed.
        """
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return

        project_id = msg.get("project_id")
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        name = msg.get("name")
        if not isinstance(name, str) or not name.strip():
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: name",
                    "field": "name",
                },
            )
            return
        name = name.strip()

        entry, validation_error = _parse_third_party_pack_entry(name, msg)
        if validation_error is not None:
            await _send(ws, validation_error)
            return

        try:
            project = await asyncio.to_thread(self._project_registry.get, project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id}",
                    "field": "project_id",
                },
            )
            return

        workspace_path = Path(project.workspace_path)
        try:
            added = await asyncio.to_thread(add_required_pack_entry, workspace_path, entry)
        except PackDependencyDeclarationError as exc:
            await _send(ws, {"type": "error", "message": str(exc)})
            return
        if not added:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": (
                        f"Pack '{name}' is already declared in this project's dependencies.json."
                    ),
                    "field": "name",
                },
            )
            return

        try:
            installed_packs = await self._install_packs(workspace_path, [])
        except DeployerError as exc:
            # The fetch-and-verify pass covers every declared pack together and
            # writes nothing on failure (`pack_sources.fetch_declared_packs`), so
            # our speculative declaration is rolled back to match: AC-004 reports
            # the specific reason, and the workspace is left exactly as it was
            # before this request, whichever declared pack the failure was in.
            await asyncio.to_thread(remove_required_pack_entry, workspace_path, name)
            await _send(ws, {"type": "error", "message": str(exc)})
            return

        registered_count, pipeline_errors = await self._reconcile_pack_pipelines(
            project.workspace_path,
            installed_packs,
            registrant=registrant,
        )
        pipeline_errors = [
            *pipeline_errors,
            *await self._reconcile_generated_packs(project.workspace_path, registrant=registrant),
        ]
        readiness = await self._pack_pipeline_readiness(project.workspace_path, installed_packs)
        await _send(
            ws,
            {
                "type": "packs_installed",
                "project_id": project.id,
                "packs_installed": list(installed_packs),
                "pipelines_registered": registered_count,
                "pipeline_errors": [error.to_dict() for error in pipeline_errors],
                "pipeline_readiness": readiness,
                "pack_permissions": await self._pack_permission_states(
                    project.workspace_path, installed_packs
                ),
            },
        )

    async def _handle_remove_pack(self, ws: ServerConnection, msg: dict) -> None:
        """Remove a pack from a project, retiring the pipelines it registered.

        The pack's registered pipelines are retired -- never deleted -- and their
        schedules stopped, so they leave the project's pipeline list while their
        records, ids and run history survive: a later install of the same pack
        restores the same pipeline ids. A pack the project installed from a
        third-party origin is then deleted from disk and its `dependencies.json`
        entry dropped. A first-party pack resolves from the platform and has no
        project copy, so removing it only retires its registrations and
        deletes nothing on disk; it returns to the packs the project can install.
        """
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            await self._send_registration_denied(ws)
            return

        project_id = msg.get("project_id")
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        pack = msg.get("pack")
        if not isinstance(pack, str) or not pack:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: pack",
                    "field": "pack",
                },
            )
            return

        pack_name_error = _invalid_pack_name_error(pack)
        if pack_name_error is not None:
            await _send(ws, pack_name_error)
            return

        try:
            project = await asyncio.to_thread(self._project_registry.get, project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id}",
                    "field": "project_id",
                },
            )
            return

        workspace_path = Path(project.workspace_path)
        try:
            pack_dir = await _resolve_removable_pack_dir(workspace_path, pack)
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve pack directory: {exc}",
                    "field": "pack",
                },
            )
            return
        first_party = is_first_party_pack(pack)
        if pack_dir is None and not first_party:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "pack_not_installed",
                    "message": f"Pack '{pack}' is not installed in this project.",
                    "field": "pack",
                },
            )
            return

        # The registrations are found by their pack-addressed config prefix, the
        # same lookup the listing's `state` is derived from, so what the client
        # shows as installed is exactly what removal retires.
        records = await asyncio.to_thread(
            self._registry.list_by_config_prefix,
            project.workspace_path,
            pack_pipeline_config_prefix(pack),
        )
        for record in records:
            if not record.retired:
                await self._retire_registration(record)

        if pack_dir is not None and not first_party:
            await asyncio.to_thread(shutil.rmtree, pack_dir)
            await asyncio.to_thread(remove_required_pack_entry, workspace_path, pack)
        await self._regenerate_agent_skill(project.workspace_path)

        await _send(
            ws,
            {
                "type": "pack_removed",
                "project_id": project.id,
                "pack": pack,
            },
        )

    async def _handle_repair_project_config(self, ws: ServerConnection, msg: dict) -> None:
        # Path-scoped by design: AC-005 frames repair as an operation on a
        # workspace path, not a project row. The handler intentionally does
        # not require the path to be registered in the `projects` table —
        # base_deploy is idempotent and safe to run on any workspace, and
        # limiting it to registered projects would prevent bootstrapping a
        # corrupt workspace before its project row exists. The path is
        # unconfined for the same reason, so only a caller who may add a
        # project may repair one.
        if not self._resolve_registrant(ws).is_permitted:
            await self._send_registration_denied(ws)
            return
        workspace_raw = msg.get("workspace_path")
        if not isinstance(workspace_raw, str) or not workspace_raw:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: workspace_path",
                    "field": "workspace_path",
                },
            )
            return
        workspace_path = Path(workspace_raw)
        if not workspace_path.is_absolute():
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "workspace_path must be absolute",
                    "field": "workspace_path",
                },
            )
            return
        if not workspace_path.is_dir():
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"workspace_path does not exist: {workspace_raw}",
                    "field": "workspace_path",
                },
            )
            return

        try:
            await asyncio.to_thread(self._deployer.base_deploy, workspace_path)
        except DeployerError as exc:
            await _send(ws, {"type": "error", "message": str(exc)})
            return

        await _send(
            ws,
            {
                "type": "project_config_repaired",
                "workspace_path": workspace_raw,
            },
        )

    # ------------------------------------------------------------------
    # REQ-SERVER-008: HITL Bidirectional contract
    # REQ-SERVER-009: HITL rich prompt content extension (content_blocks)
    # ------------------------------------------------------------------

    async def _validate_hitl_content_blocks(
        self, content_blocks: list[dict] | None, pipeline_id: str | None
    ) -> dict | None:
        """Validate `file_ref` existence and `image` size cap on a turn's content blocks.

        Called when constructing the `hitl.get_chunk` response that carries
        the blocks (AC-003/AC-004), since both block types are server/
        pipeline-authored prompt content, not client input. Returns a
        structured error envelope for the first invalid block, or `None`
        when every block is valid (or there are none to validate).
        """
        if not content_blocks:
            return None

        workspace_root: Path | None = None
        if pipeline_id:
            try:
                record = self._registry.get(pipeline_id)
            except PipelineNotFoundError:
                record = None
            if record is not None:
                workspace_root = Path(record.workspace_path)

        max_image_bytes = _max_content_block_image_bytes()
        for block in content_blocks:
            if not isinstance(block, dict):
                continue
            block_type = block.get("type")
            if block_type == "file_ref":
                error = await self._validate_hitl_file_ref_block(block, workspace_root)
                if error is not None:
                    return error
            elif block_type == "image":
                error = _validate_hitl_image_block(block, max_image_bytes)
                if error is not None:
                    return error
        return None

    async def _validate_hitl_file_ref_block(
        self, block: dict, workspace_root: Path | None
    ) -> dict | None:
        """Resolve a `file_ref` block's `path` under its project's workspace (AC-003).

        Reuses the same workspace-containment resolution as the server-side
        filesystem browser (`_resolve_within_workspace`) so a `file_ref` can
        never escape its owning workspace via `..` traversal or a symlink.
        """
        path = block.get("path")
        if not path or workspace_root is None:
            return _hitl_artifact_not_found_error(path)
        try:
            resolved = await _resolve_within_workspace(workspace_root, str(path))
        except _PathOutsideWorkspaceError:
            return _hitl_artifact_not_found_error(path)
        except OSError:
            return _hitl_artifact_not_found_error(path)
        exists = await asyncio.to_thread(resolved.is_file)
        if not exists:
            return _hitl_artifact_not_found_error(path)
        return None

    async def _handle_hitl_get(self, ws: ServerConnection, msg: dict) -> None:
        run_id = msg.get("run_id")
        node_run_id = msg.get("node_run_id")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return

        item: HitLItem | None = await asyncio.to_thread(
            self._store.get_hitl_item_by_node_run, run_id, node_run_id
        )
        if item is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"HITL item not found for run_id={run_id!r}, node_run_id={node_run_id!r}",
                },
            )
            return
        if item.status != HitLStatus.PENDING:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "already_resolved",
                    "message": "No open HITL turn for this node run",
                },
            )
            return

        # REQ-SERVER-009 AC-003/AC-004: validate structured content before
        # streaming any chunk -- a malformed `file_ref` or oversized `image`
        # refuses the whole response rather than a partial, unusable one.
        content_error = await self._validate_hitl_content_blocks(
            item.content_blocks, item.pipeline_id
        )
        if content_error is not None:
            await _send(ws, content_error)
            return

        content = item.content
        chunks = [
            content[i : i + _HITL_CHUNK_SIZE] for i in range(0, len(content), _HITL_CHUNK_SIZE)
        ] or [""]
        for index, chunk in enumerate(chunks):
            response: dict = {
                "type": "hitl.get_chunk",
                "run_id": run_id,
                "node_run_id": node_run_id,
                "index": index,
                "content": chunk,
                "turn_index": item.turn_index,
                "final": index == len(chunks) - 1,
                "created_at": item.created_at,
                "reprompt": bool(item.reprompt),
            }
            # AC-001: content_blocks attaches only on the final chunk of the
            # turn -- it is logically atomic, unlike `content` which is
            # chunked purely for byte-size reasons.
            if response["final"] and item.content_blocks:
                response["content_blocks"] = item.content_blocks
            # REQ-CLI-037: the recommended answer rides the final chunk only and is
            # absent when the gate offers none; `reason` is absent when not given.
            if response["final"] and item.recommended is not None:
                recommended: dict = {"value": item.recommended}
                if item.recommended_reason is not None:
                    recommended["reason"] = item.recommended_reason
                response["recommended"] = recommended
            await _send(ws, response)

    async def _handle_hitl_history(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-050 AC-016: replay the full HITL conversation for a node run.

        Unlike `hitl.get` (which serves only the single open PENDING turn), this
        returns every persisted turn for the node run — agent prompt and the
        human's reply — ordered by `turn_index`, regardless of node-run status.
        It is the durable history source the unified thread screen loads on open
        so an already-running or terminal node renders its complete conversation
        read-only.

        The screen keys on `(run_id, node_id)` — the DAG node identifier it
        always carries — because a thread opened from the drawer on a terminal
        node has no `node_run_id`. The latest node run for that node id is
        resolved here; an absent node run (node never paused / never started)
        yields an empty turn list rather than an error.

        The response also carries the resolved node run's persisted agent
        output chunks (`output_chunks`, seq order) so the unified thread
        replays the full streamed transcript on open — the persistence
        REQ-PIPELINE-058 introduced exists precisely so reopened runs replay
        the stream.

        The optional ``variable_scope`` (REQ-UI-113) pins the resolution to
        that exact scope's node run instead of the parent-preferred rule.
        """
        run_id = msg.get("run_id")
        node_id = msg.get("node_id")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not node_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_id",
                    "field": "node_id",
                },
            )
            return

        variable_scope = msg.get("variable_scope") or None
        node_run_id = await asyncio.to_thread(
            self._resolve_node_run_id, run_id, node_id, variable_scope
        )
        turns: list[dict] = []
        output_chunks: list[dict] = []
        if node_run_id is not None:
            items = await asyncio.to_thread(
                self._store.list_hitl_items_by_node_run, run_id, node_run_id
            )
            authors = await self._describe_answer_authors(ws, items)
            turns = [
                _hitl_history_turn(item)
                | ({"answered_by": authors[item.answered_by]} if item.answered_by else {})
                for item in items
            ]
            # The node run's persisted agent output stream is part of the
            # durable thread history: a thread opened on an already-running or
            # terminal node must replay the reasoning/tool-call transcript, not
            # only the HITL turns. Carrying it in the same response keeps the
            # thread load a single round trip and stays backward compatible
            # (clients that ignore the field behave as before).
            chunk_rows = await asyncio.to_thread(
                self._run_monitor.list_output_chunks_for_node_run, node_run_id
            )
            output_chunks = [
                {
                    "seq": row["seq"],
                    "stream": row["stream"],
                    "content": row["content"],
                }
                for row in chunk_rows
            ]

        await _send(
            ws,
            {
                "type": "hitl.history",
                "run_id": run_id,
                "node_id": node_id,
                "node_run_id": node_run_id,
                "turns": turns,
                "output_chunks": output_chunks,
            },
        )

    def _resolve_node_run_id(
        self, run_id: str, node_id: str, variable_scope: str | None = None
    ) -> str | None:
        """Resolve the latest node-run id for a `(run_id, node_id)` pair.

        `node_id` is the DAG node identifier the UI carries. It matches either
        the engine storage key (`node_runs.node_id`) or the author-facing alias
        (`node_runs.short_id`, REQ-PIPELINE-029). The most-recently-created
        matching node run wins so a re-run resolves to its newest attempt.

        The invoking pipeline's OWN node runs take precedence over ones recorded
        inside a subpipeline (REQ-PIPELINE-030 AC-010, bug-010): the two share
        the invoking run's id but belong to different DAGs, so a node id present
        on both sides of the boundary would otherwise route a parent node's
        per-node action onto the sub-run's node run — and, because the sub-run
        starts later, the recency rule makes it win.

        The scope rule is a PREFERENCE, not an exclusion (bug-013). A HITL or
        agent node INSIDE a subpipeline is a supported shape and its only node
        run is invocation-scoped; excluding sub-scoped rows outright resolved
        nothing for it, so `hitl.history` returned an empty conversation for
        every such thread the chat drawer legitimately lists. Falling back to a
        sub-scoped match only when the invoking pipeline has no row of its own
        keeps the parent winning a collision while still addressing a node that
        exists on the sub side alone.
        """
        states = self._run_monitor.list_run_node_run_states(run_id)
        matches = [
            entry
            for entry in states
            if entry["node_id"] == node_id or entry.get("short_id") == node_id
        ]
        if variable_scope is not None:
            # REQ-UI-113: a monitor drilled into a sub-pipeline names the exact
            # scope, so the preference rule below is replaced by an exact match.
            matches = [
                entry
                for entry in matches
                if (entry.get("variable_scope") or run_id) == variable_scope
            ]
        if not matches:
            return None
        own_scope = [entry for entry in matches if belongs_to_run_scope(entry, run_id)]
        preferred = own_scope or matches
        # list_run_node_run_states orders by `start_timestamp ASC, rowid ASC`
        # (an explicit query contract — not implicit SQLite scan order), so the
        # last match is the most recent attempt for this node id (arch-002).
        return preferred[-1]["id"]

    async def _ended_run_error(self, run_id: str) -> dict | None:
        """The refusal for answering a question of a run that has ended, else ``None``.

        Nothing reads the answer once a run is over, and recording it would move
        the node run back to ``running``.
        """
        run = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
        if run is None or run["status"] not in _TERMINAL_RUN_STATUSES:
            return None
        return {
            "type": "error",
            "code": "run_ended",
            "message": f"run {run_id} has already ended ({run['status']}); "
            "its question can no longer be answered",
        }

    async def _handle_hitl_respond_message(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-SERVER-021 AC-002: mid-dialogue reply — node stays paused, message persisted."""
        session = self._authenticated[ws]
        run_id = msg.get("run_id")
        node_run_id = msg.get("node_run_id")
        response = msg.get("response")
        turn_index = msg.get("turn_index")
        selected_choice = msg.get("selected_choice")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return
        if response is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: response",
                    "field": "response",
                },
            )
            return
        if turn_index is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: turn_index",
                    "field": "turn_index",
                },
            )
            return

        item: HitLItem | None = await asyncio.to_thread(
            self._store.get_hitl_item_by_node_run, run_id, node_run_id
        )
        if item is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"HITL item not found for run_id={run_id!r}, node_run_id={node_run_id!r}",
                },
            )
            return
        ended_error = await self._ended_run_error(run_id)
        if ended_error is not None:
            await _send(ws, ended_error)
            return
        if item.status == HitLStatus.RESOLVED:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "already_resolved",
                    "message": "HITL item has already been resolved",
                },
            )
            return
        if turn_index != item.turn_index:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "turn_index_mismatch",
                    "message": (
                        f"turn_index {turn_index} does not match the open item's turn_index {item.turn_index}"
                    ),
                    "field": "turn_index",
                },
            )
            return

        # REQ-SERVER-009 AC-002: a submitted selected_choice must match one
        # of the options offered by the turn's `choice` content block.
        if selected_choice is not None:
            choice_error = _validate_hitl_selected_choice(selected_choice, item.content_blocks)
            if choice_error is not None:
                await _send(ws, choice_error)
                return

        # Mode-gated multi-user write enforcement: a non-owner may author a
        # prompt to the agent thread only in api-key mode with the workspace
        # multi-user-write toggle on and a read-write allowlist entry. This is
        # the single server-side enforcement point, so it applies uniformly to
        # every client regardless of any client-side control hiding.
        denial = await self._authorize_agent_thread_write(ws, item)
        if denial is not None:
            await _send(ws, denial)
            return

        # Persist the mid-dialogue message in the node's single (agent) thread
        # so the full conversation is queryable after node termination and is
        # read back at accept time to build the agent's response (REQ-UI-050).
        # A valid selected_choice is appended as the trailing line, mirroring
        # the last-non-empty-line convention `_coerce_choice` already applies
        # to file-protocol dialog answers (pipeline/artalized_pipeline/runner.py),
        # so downstream choice-aware consumers pick it up the same way.
        message_content = str(response)
        if selected_choice is not None:
            message_content = f"{message_content}\n{selected_choice}"
        node_message = NodeMessage.new(
            pipeline_id=item.pipeline_id,
            node_label=item.node_label or "",
            thread_type=ThreadType.AGENT,
            author_id=session.user_sub,
            content=message_content,
        )
        await asyncio.to_thread(self._store.save_node_message, node_message)

        # Node run remains in hitl_needed / paused — no status transition.

        # The reply is NOT echoed back as a prompt chunk: the UI renders the
        # human turn as its own reply bubble (NodeThreadController appends a
        # ReplySegment on send). Echoing it into the open prompt buffer made the
        # answer appear twice — inlined as a "You: …" line inside the agent
        # prompt block and again as the reply bubble (bug-001). The persisted
        # node message above is the durable record read back on history replay.
        await _send(
            ws,
            {
                "type": "hitl.respond.message_ok",
                "run_id": run_id,
                "node_run_id": node_run_id,
            },
        )

    async def _handle_hitl_respond_accept(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-SERVER-021 AC-003: finalising accept — resolves item and resumes downstream."""
        run_id = msg.get("run_id")
        node_run_id = msg.get("node_run_id")
        turn_index = msg.get("turn_index")
        selected_choice = msg.get("selected_choice")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return
        if turn_index is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: turn_index",
                    "field": "turn_index",
                },
            )
            return

        item: HitLItem | None = await asyncio.to_thread(
            self._store.get_hitl_item_by_node_run, run_id, node_run_id
        )
        if item is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"HITL item not found for run_id={run_id!r}, node_run_id={node_run_id!r}",
                },
            )
            return
        ended_error = await self._ended_run_error(run_id)
        if ended_error is not None:
            await _send(ws, ended_error)
            return
        if item.status == HitLStatus.RESOLVED:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "already_resolved",
                    "message": "HITL item has already been resolved",
                },
            )
            return
        if turn_index != item.turn_index:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "turn_index_mismatch",
                    "message": (
                        f"turn_index {turn_index} does not match the open item's turn_index {item.turn_index}"
                    ),
                    "field": "turn_index",
                },
            )
            return

        # REQ-SERVER-009 AC-002: same membership check as hitl.respond.message
        # -- accept can carry selected_choice directly for a one-step choice
        # answer with no preceding respond.message turn.
        if selected_choice is not None:
            choice_error = _validate_hitl_selected_choice(selected_choice, item.content_blocks)
            if choice_error is not None:
                await _send(ws, choice_error)
                return

        # Mode-gated multi-user write enforcement (REQ-SERVER-013 AC-001/AC-004):
        # resolving an open HITL turn and resuming downstream execution is an
        # agent-thread control/write action, so it is gated by the SAME
        # server-side check as prompt authoring (hitl.respond.message). This is
        # the single enforcement point shared by both agent-thread mutations, so
        # the owner check / oauth-personal lock / api-key read-write allowlist
        # applies uniformly to every client regardless of any client-side
        # control hiding.
        denial = await self._authorize_agent_thread_write(ws, item)
        if denial is not None:
            await _send(ws, denial)
            return

        item.status = HitLStatus.RESOLVED
        item.updated_at = utcnow()
        # REQ-SERVER-021 AC-003: build the response from accumulated
        # mid-dialogue messages saved by hitl.respond.message. The pipeline
        # subprocess polls hitl_items.response; leaving it None causes
        # _execute_hitl_native to raise NodeExecutionError (subprocess_died).
        # Collect all agent-thread messages for this pipeline+label created
        # at or after the item's created_at, join them as the response.
        # Falls back to an empty string when no message was ever sent (the
        # human pressed Accept without any prior Send turn).
        messages = await asyncio.to_thread(
            self._store.list_node_messages,
            item.pipeline_id,
            item.node_label or "",
            ThreadType.AGENT,
        )
        relevant = [m.content for m in messages if m.created_at >= item.created_at]
        item.response = "\n".join(relevant) if relevant else ""
        # A valid selected_choice submitted directly on accept becomes the
        # trailing line of the response, same convention as respond.message.
        if selected_choice is not None:
            item.response = (
                f"{item.response}\n{selected_choice}" if item.response else str(selected_choice)
            )
        item.answered_by = self._requesting_subject(ws)
        await asyncio.to_thread(self._store.save_hitl_item, item)

        # Transition the node run out of hitl_needed state. REQ-SERVER-037
        # AC-004: on a paused run the node is frozen (SIGSTOP) rather than
        # continued, so it makes no progress until `runs.resume`.
        suspended = await self._suspend_hitl_reply_target(run_id, node_run_id)
        target_status = await asyncio.to_thread(
            self._run_monitor.settle_answered_node_run,
            node_run_id,
            "paused" if suspended else "running",
        )

        # Emit immediate state-transition push to run subscribers.
        subscribers = self._run_subs.get(run_id, set())
        if subscribers:
            # REQ-PIPELINE-029: prefer short_id for human-readable surfaces.
            node_id = await asyncio.to_thread(
                self._run_monitor.get_node_id_for_node_run, node_run_id
            )
            short_id = await asyncio.to_thread(
                self._run_monitor.get_short_id_for_node_run, node_run_id
            )
            name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
            # The boundary tag every `node_run_state_changed` frame carries
            # (AC-010, bug-016). Resolved per node run here because this
            # emitter never lists the run's rows.
            variable_scope = await asyncio.to_thread(
                self._run_monitor.get_variable_scope_for_node_run, node_run_id
            )
            resolved_node_id = node_id or node_run_id
            resolved_short_id = short_id or resolved_node_id
            await self._push_to_subscribers(
                subscribers,
                {
                    "type": "node_run_state_changed",
                    "run_id": run_id,
                    "node_run_id": node_run_id,
                    "node_id": resolved_node_id,
                    "short_id": resolved_short_id,
                    "node_name": _display_node_name(
                        name_map, resolved_short_id, variable_scope, run_id
                    ),
                    "status": target_status,
                    "variable_scope": variable_scope,
                },
            )

        await _send(
            ws,
            {
                "type": "hitl.respond.accept_ok",
                "run_id": run_id,
                "node_run_id": node_run_id,
            },
        )

    async def _handle_hitl_review_decide(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-051 AC-005/AC-006: headless approve/reject for a review node.

        REQ-SERVER-041: an approval may carry the reviewer's `edited_output`,
        validated against the producer's output schema and recorded as an
        edited approval, so one decision both edits and approves.

        Distinct from `hitl.respond.accept` (a freeform agent-dialogue
        reply): the decision here is a closed enum (`approved` / `rejected`)
        with optional structured `feedback`, and — unlike a plain HITL
        reply — what happens next (route downstream vs. re-run the reviewed
        producer with the feedback) is entirely the engine's own poll-loop
        decision, read back from the resolved item. This handler's only job
        is recording the decision so the engine can read it back; it never
        touches node execution itself, preserving headless-first execution
        (AC-005) — no UI session is required to drive this call, only an
        authenticated connection.
        """
        run_id = msg.get("run_id")
        node_run_id = msg.get("node_run_id")
        decision = msg.get("decision")
        feedback = msg.get("feedback")
        edited_output = msg.get("edited_output")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return
        if decision not in ("approved", "rejected"):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": "'decision' must be one of 'approved', 'rejected'",
                    "field": "decision",
                },
            )
            return
        if decision == "rejected" and not (isinstance(feedback, str) and feedback.strip()):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": (
                        "'feedback' is required (non-empty string) when decision is 'rejected'"
                    ),
                    "field": "feedback",
                },
            )
            return
        if decision == "rejected" and edited_output is not None:
            await _send(
                ws,
                _invalid_edited_output_field(
                    "invalid_field", "'edited_output' is only valid with decision 'approved'"
                ),
            )
            return

        item: HitLItem | None = await asyncio.to_thread(
            self._store.get_hitl_item_by_node_run, run_id, node_run_id
        )
        if item is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": (
                        f"HITL item not found for run_id={run_id!r}, node_run_id={node_run_id!r}"
                    ),
                },
            )
            return
        ended_error = await self._ended_run_error(run_id)
        if ended_error is not None:
            await _send(ws, ended_error)
            return
        if item.status == HitLStatus.RESOLVED:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "already_resolved",
                    "message": "HITL item has already been resolved",
                },
            )
            return
        if not _is_review_item(item):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_a_review_item",
                    "message": "hitl.review.decide only applies to a review-node HITL item",
                },
            )
            return

        # Mode-gated multi-user write enforcement, the same single server-side
        # check every other agent-thread write action (reply, accept) is
        # gated by (REQ-SERVER-013 AC-001/AC-004) — a review decision resumes
        # downstream execution exactly like an accept does.
        denial = await self._authorize_agent_thread_write(ws, item)
        if denial is not None:
            await _send(ws, denial)
            return

        response_payload: dict = {
            "decision": decision,
            "feedback": feedback if isinstance(feedback, str) else None,
        }
        if edited_output is not None:
            # REQ-SERVER-041: refuse before resolving, so a refused edit leaves
            # the item open and the review node `hitl_needed`.
            review_block = _review_block(item)
            refusal = _edited_output_refusal(review_block, edited_output)
            if refusal is not None:
                await _send(ws, refusal)
                return
            response_payload.update(
                {
                    "edited": True,
                    "original_output": review_block.get("in_band_output"),
                    "edited_output": edited_output,
                    "deciding_identity": await self._review_deciding_identity(ws),
                }
            )

        item.status = HitLStatus.RESOLVED
        item.updated_at = utcnow()
        item.response = json.dumps(response_payload)
        item.answered_by = self._requesting_subject(ws)
        await asyncio.to_thread(self._store.save_hitl_item, item)

        # Transition the node run out of hitl_needed state -- the engine's own
        # poll loop (not this handler) decides what happens next.
        # REQ-SERVER-037 AC-004: on a paused run the node is frozen (SIGSTOP)
        # rather than continued, so it makes no progress until `runs.resume`.
        suspended = await self._suspend_hitl_reply_target(run_id, node_run_id)
        target_status = await asyncio.to_thread(
            self._run_monitor.settle_answered_node_run,
            node_run_id,
            "paused" if suspended else "running",
        )

        subscribers = self._run_subs.get(run_id, set())
        if subscribers:
            node_id = await asyncio.to_thread(
                self._run_monitor.get_node_id_for_node_run, node_run_id
            )
            short_id = await asyncio.to_thread(
                self._run_monitor.get_short_id_for_node_run, node_run_id
            )
            name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
            variable_scope = await asyncio.to_thread(
                self._run_monitor.get_variable_scope_for_node_run, node_run_id
            )
            resolved_node_id = node_id or node_run_id
            resolved_short_id = short_id or resolved_node_id
            await self._push_to_subscribers(
                subscribers,
                {
                    "type": "node_run_state_changed",
                    "run_id": run_id,
                    "node_run_id": node_run_id,
                    "node_id": resolved_node_id,
                    "short_id": resolved_short_id,
                    "node_name": _display_node_name(
                        name_map, resolved_short_id, variable_scope, run_id
                    ),
                    "status": target_status,
                    "variable_scope": variable_scope,
                },
            )

        await _send(
            ws,
            {
                "type": "hitl.review.decide_ok",
                "run_id": run_id,
                "node_run_id": node_run_id,
                "decision": decision,
            },
        )

    async def _review_deciding_identity(self, ws: ServerConnection) -> dict:
        """Return who is deciding on `ws`: the add-on identity, else the user.

        REQ-SERVER-041: recorded on an edited approval as `{"kind": "addon" |
        "user", "id": <identity>}`.
        """
        addon_identity = await self._request_addon_identity(ws)
        if addon_identity is not None:
            return {"kind": "addon", "id": addon_identity}
        session = self._request_session(ws)
        return {"kind": "user", "id": session.user_sub if session else None}

    # ------------------------------------------------------------------
    # REQ-SERVER-022: HITL draft artifact read path
    # ------------------------------------------------------------------

    async def _handle_node_run_draft_get(self, ws: ServerConnection, msg: dict) -> None:
        """Return the current HITL draft for a node_run_id.

        Authorisation (REQ-SERVER-022 AC-003): the workspace owner may read every
        draft, however they signed in. Anyone else has to have registered the
        project: ``node_run_id → run → pipeline → project → owner_id`` is resolved
        and compared with the ``user_sub`` of the session. The empty-state contract (AC-004) returns
        ``{"draft": null}`` when no draft has been written yet.
        """
        node_run_id = msg.get("node_run_id")
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return

        session = self._authenticated.get(ws)
        if session is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "unauthenticated",
                    "message": "Authentication required",
                },
            )
            return

        pipeline_id = await asyncio.to_thread(
            self._run_monitor.get_pipeline_id_for_node_run, node_run_id
        )
        if pipeline_id is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No node run with id {node_run_id!r}",
                },
            )
            return

        pipeline = await asyncio.to_thread(self._store.get_pipeline, pipeline_id)
        if pipeline is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No pipeline record for node run {node_run_id!r}",
                },
            )
            return

        project = await asyncio.to_thread(
            self._store.get_project_by_workspace_path,
            pipeline.workspace_path,
        )
        owner_id = project.owner_id if project is not None else None

        # A null owner_id means the project pre-dates owner tracking, so nobody
        # but the workspace owner can claim it.
        registered_project = owner_id is not None and owner_id == session.user_sub
        if not registered_project and not self._is_owner_person(ws, session):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "forbidden",
                    "message": "Not authorised to read drafts for this node run",
                },
            )
            return

        draft = await asyncio.to_thread(self._store.get_draft, node_run_id)
        await _send(
            ws,
            {
                "type": "node_run.draft",
                "node_run_id": node_run_id,
                "draft": draft.to_wire() if draft is not None else None,
            },
        )

    # ------------------------------------------------------------------
    # REQ-SERVER-002: Run Monitoring endpoints (AC-001 through AC-006)
    # ------------------------------------------------------------------

    async def _handle_runs_list(self, ws: ServerConnection, msg: dict) -> None:
        """List the runs of one pipeline, or of every pipeline of a project.

        A request naming `pipeline_id` lists that pipeline's runs. A request naming
        only `project_id` lists the project's runs across all its pipelines, newest
        first, each run also carrying `pipeline_name`, so a client enumerating a
        project needs one request rather than one per pipeline.
        """
        pipeline_id = msg.get("pipeline_id") or None
        project_id = msg.get("project_id")
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        branch_name = msg.get("branch_name") or None
        status = msg.get("status") or None
        statuses = msg.get("statuses")
        since = msg.get("since") or None
        until = msg.get("until") or None
        page = msg.get("page", 0)
        page_size = msg.get("page_size", 20)

        if not isinstance(page, int) or page < 0:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "page must be a non-negative integer",
                    "field": "page",
                },
            )
            return
        if not isinstance(page_size, int) or page_size < 1:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "page_size must be a positive integer",
                    "field": "page_size",
                },
            )
            return
        # AC-005: reject malformed filter values with a structured error rather
        # than forwarding them into SQL, where a bad `status` matches nothing and
        # a bad `since`/`until` degrades to a lexicographic string comparison
        # against ISO timestamps and silently returns wrong/empty results.
        # A well-formed `since`/`until` is normalized through the run_monitor
        # canonicalizer -- the single source of truth for the stored timestamp
        # form -- so the lexicographic bound comparison in `list_runs` is
        # temporally correct even for non-canonical (offset / no-microsecond)
        # inputs (AC-001 / OQ-4 inclusive time-range semantics).
        if status is not None and status not in _VALID_RUN_STATUSES:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"status must be one of {sorted(_VALID_RUN_STATUSES)}",
                    "field": "status",
                },
            )
            return
        if statuses is not None and not _is_valid_status_list(statuses):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": (
                        "statuses must be a non-empty list of run statuses, each one of "
                        f"{sorted(_VALID_RUN_STATUSES)}"
                    ),
                    "field": "statuses",
                },
            )
            return
        if since is not None:
            since = canonicalize_timestamp_text(since)
            if since is None:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": "since must be an ISO-8601 timestamp",
                        "field": "since",
                    },
                )
                return
        if until is not None:
            until = canonicalize_timestamp_text(until)
            if until is None:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": "until must be an ISO-8601 timestamp",
                        "field": "until",
                    },
                )
                return

        if pipeline_id is None:
            denial = await self._authorize_project_visibility(
                ws, self._request_session(ws), project_id
            )
            if denial is not None:
                await _send(ws, denial)
                return

        runs, has_more = await asyncio.to_thread(
            self._run_monitor.list_runs,
            pipeline_id,
            project_id,
            branch_name=branch_name,
            status=status,
            statuses=statuses,
            since=since,
            until=until,
            page=page,
            page_size=page_size,
        )
        reply = {
            "type": "runs_list",
            "runs": runs,
            "page": page,
            "page_size": page_size,
            "has_more": has_more,
        }
        # A client has several listings in flight at once (pages, pipelines),
        # so the reply names the request it answers (REQ-BUG-039).
        request_id = _current_request_id.get()
        if request_id is not None:
            reply["request_id"] = request_id
        await _send(ws, reply)

    async def _worktree_held_by_other_run(self, lock_key: str | None) -> dict | None:
        """Return the active lock on *lock_key*, or ``None`` when it is free.

        Advisory pre-check for ``trigger_pipeline``; the runner's acquire stays
        authoritative for the race.
        """
        if lock_key is None or self._worktree_lock_store is None:
            return None
        store = self._worktree_lock_store
        lock = await asyncio.to_thread(store.get_lock, lock_key)
        if lock is None or await asyncio.to_thread(store.is_stale, lock_key):
            return None
        return lock

    async def _handle_worktrees_list(self, ws: ServerConnection, msg: dict) -> None:
        """Report which worktrees of a project are held by an active run (REQ-PLATFORM-058)."""
        project_id = msg.get("project_id")
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        denial = await self._authorize_project_visibility(
            ws, self._authenticated.get(ws), project_id
        )
        if denial is not None:
            await _send(ws, denial)
            return
        locks = (
            await asyncio.to_thread(self._worktree_lock_store.list_active_locks)
            if self._worktree_lock_store is not None
            else []
        )
        pipeline_by_run = await asyncio.to_thread(
            self._run_monitor.pipeline_ids_for_runs_in_project,
            [lock["run_id"] for lock in locks],
            project_id,
        )
        worktrees = []
        for lock in locks:
            pipeline_id = pipeline_by_run.get(lock["run_id"])
            if pipeline_id is None:
                continue
            worktrees.append(
                {
                    "worktree_path": lock["worktree_path"],
                    "run_id": lock["run_id"],
                    "pipeline_id": pipeline_id,
                    "pipeline_name": self._pipeline_display_name(pipeline_id),
                    "acquired_at": lock["acquired_at"],
                }
            )
        await _send(
            ws, {"type": "worktrees_list", "project_id": project_id, "worktrees": worktrees}
        )

    async def _compute_project_lines(self, project_id: str) -> list[dict]:
        """Lines of work for *project_id*, grouped from persisted run facts."""
        runs = await asyncio.to_thread(self._run_monitor.list_project_runs_for_lines, project_id)
        return await asyncio.to_thread(compute_lines_of_work, runs, Path)

    async def _handle_lines_list(self, ws: ServerConnection, msg: dict) -> None:
        """Group a project's runs into lines of work (REQ-PLATFORM-059)."""
        project_id = msg.get("project_id")
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        denial = await self._authorize_project_visibility(
            ws, self._authenticated.get(ws), project_id
        )
        if denial is not None:
            await _send(ws, denial)
            return
        lines = await self._compute_project_lines(project_id)
        await _send(ws, {"type": "lines_list", "project_id": project_id, "lines": lines})

    async def _push_line_changes(self, project_id: str, subscribers: set) -> None:
        """Push ``line_of_work_changed`` for each new or changed line.

        Like ``run_state_changed``, the first cycle after a project gains its
        first subscriber reports every existing line (the cache starts empty).
        """
        known = self._known_lines_project.setdefault(project_id, {})
        for line in await self._compute_project_lines(project_id):
            if known.get(line["line_id"]) != line:
                known[line["line_id"]] = line
                await self._push_to_subscribers(
                    subscribers,
                    {"type": "line_of_work_changed", "project_id": project_id, "line": line},
                )

    def _pipeline_display_name(self, pipeline_id: str) -> str:
        """Config-stem name for *pipeline_id*, falling back to the id when unknown."""
        try:
            record = self._registry.get(pipeline_id)
        except Exception:
            return pipeline_id
        return Path(record.pipeline_config).stem or pipeline_id

    async def notify_worktree_lock_change(self, event: dict) -> None:
        """Push a ``worktree_lock_changed`` frame to the run's project subscribers."""
        project_id = await self._scope_for_run(event["run_id"])
        frame = {"type": "worktree_lock_changed", "project_id": project_id, **event}
        await self._push_to_subscribers(self._project_subs.get(project_id, set()), frame)

    async def notify_repair_integration_change(
        self, run_id: str, node_run_id: str, integration: dict
    ) -> None:
        """Push `node_run.integration_changed` to the run's subscribers (REQ-PIPELINE-123).

        The integration is decided after the recovering run has ended, which no run-state change
        announces, so a client viewing the run would otherwise only see it on its next fetch.
        """
        project_id = await self._scope_for_run(run_id)
        frame = {
            "type": "node_run.integration_changed",
            "project_id": project_id,
            "run_id": run_id,
            "node_run_id": node_run_id,
            "integration": {
                key: integration[key]
                for key in ("status", "pipeline", "integration_run_id", "reason", "finding_path")
            },
        }
        await self._push_to_subscribers(self._run_subs.get(run_id, set()), frame)

    async def _handle_runs_get(self, ws: ServerConnection, msg: dict) -> None:
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {"type": "error", "message": "Missing required field: run_id", "field": "run_id"},
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        # `null` is a value the client sent, so only a missing member means the full record.
        summary = "view" in msg
        if summary and msg["view"] != SUMMARY_VIEW:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": f"view must be {SUMMARY_VIEW!r}, or be left out for the full record",
                    "field": "view",
                },
            )
            return

        run = await asyncio.to_thread(
            self._run_monitor.get_run_with_node_runs, run_id, project_id, summary=summary
        )
        if run is None:
            await _send(
                ws, {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"}
            )
            return
        if not summary:
            await asyncio.to_thread(self._attach_resolved_inputs, run)
            await asyncio.to_thread(self._attach_fan_out_branches, run)
        name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
        _attach_node_names(run, name_map, run_id)
        await _send(ws, {"type": "run", "run": run})

    def _attach_fan_out_branches(self, run: dict) -> None:
        """Attach the branch statuses of the run's fan-outs to the `runs.get` payload.

        REQ-BUG-035 AC-003: the branches of a sequential fan-out that have not
        started are visible as `pending` while the run is live. The rows come
        through the state-store accessor (no raw SQL outside the state-store
        module); a store that holds no run variables yet yields an empty list.
        """
        run_id = run.get("id")
        rows: list[dict] = []
        if run_id:
            try:
                rows = self._store.list_fan_out_branches(run_id, FAN_OUT_DEFINITION_HASH_KEY)
            except Exception:
                # The state tables may not exist yet (no run has written
                # variables): degrade to an empty list rather than failing runs.get.
                rows = []
        run["fan_out_branches"] = project_fan_out_branches(rows, run.get("status"))

    def _attach_resolved_inputs(self, run: dict) -> None:
        """Attach each node run's resolved input values to the `runs.get` payload.

        REQ-UI-036 AC-003: the detail panel's Resolved Inputs sub-section lists
        each input parameter with its resolved runtime value. REQ-PIPELINE-028
        AC-005 persists these to the run-scoped variable store under scope
        `nodes.<storage_key>.input` (keyed by the node_run's `node_id` storage
        key). Read them through the state-store accessor (REQ-PLATFORM-013
        AC-002: no raw SQL outside the state-store module). A node that has not
        started, or whose inputs were never written, yields an empty map so the
        client omits the sub-section.

        The variable namespace comes from the node run's own `variable_scope`
        (REQ-PIPELINE-030 arch-002), not from the run id. A node inside a
        subpipeline is recorded under the parent's bare `run_id` -- it belongs to
        the same run -- but its variables live in the namespace the invoking node
        qualified, which cannot be reconstructed from the row's other fields. A
        row written before that column existed carries NULL and means the bare
        run id.
        """
        run_id = run.get("id")
        if not run_id:
            return
        for node_run in run.get("node_runs", []):
            storage_key = node_run.get("node_id")
            scope_key = node_run.get("variable_scope") or run_id
            resolved: dict[str, str] = {}
            if storage_key:
                try:
                    resolved = self._store.list_variables(scope_key, f"nodes.{storage_key}.input")
                except Exception:
                    # The run_variables table may not exist yet (no run has
                    # written variables) — degrade to an empty map rather than
                    # failing the whole runs.get response.
                    resolved = {}
            node_run["resolved_inputs"] = resolved

    async def _handle_runs_usage(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-090 AC-001: the run's token ledger, one entry per invocation.

        The single export surface consumed by both the CLI and the UI. Optional
        `node_ids` / `models` list filters narrow the result. Token-only: the
        reply carries no cost and no rendering fields.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {"type": "error", "message": "Missing required field: run_id", "field": "run_id"},
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        for list_field in ("node_ids", "models"):
            value = msg.get(list_field)
            if value is not None and not (
                isinstance(value, list) and all(isinstance(item, str) for item in value)
            ):
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Field {list_field!r} must be a list of strings when present",
                        "field": list_field,
                    },
                )
                return
        usage = await asyncio.to_thread(
            self._run_monitor.get_run_usage,
            run_id,
            project_id,
            msg.get("node_ids"),
            msg.get("models"),
        )
        if usage is None:
            await _send(
                ws, {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"}
            )
            return
        await _send(ws, {"type": "run_usage", **usage})

    async def _handle_node_history_list(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-SERVER-039 AC-002: paged, filterable executions of one node identity."""
        project_id = msg.get("project_id")
        identity = msg.get("identity")
        for field_name, value in (("project_id", project_id), ("identity", identity)):
            if not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Missing required field: {field_name}",
                        "field": field_name,
                    },
                )
                return
        filters = await self._filters_or_error(ws, msg)
        if filters is None:
            return
        try:
            page = await asyncio.to_thread(
                self._run_monitor.list_node_history,
                project_id,
                identity,
                filters,
                msg.get("cursor"),
                msg.get("limit"),
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "node_history", **page})

    async def _handle_node_history_get(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-SERVER-039 AC-003: one execution's detail."""
        project_id = msg.get("project_id")
        node_run_id = msg.get("node_run_id")
        for field_name, value in (("project_id", project_id), ("node_run_id", node_run_id)):
            if not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Missing required field: {field_name}",
                        "field": field_name,
                    },
                )
                return
        detail = await asyncio.to_thread(
            self._run_monitor.get_node_history_execution, project_id, node_run_id
        )
        if detail is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Node execution not found: {node_run_id!r}",
                },
            )
            return
        await _send(ws, {"type": "node_history_execution", **detail})

    @staticmethod
    async def _missing_required_field(
        ws: ServerConnection, msg: dict, field_names: tuple[str, ...]
    ) -> bool:
        """Send the missing-field error for the first absent field; True when one was missing."""
        for field_name in field_names:
            if not msg.get(field_name):
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Missing required field: {field_name}",
                        "field": field_name,
                    },
                )
                return True
        return False

    @staticmethod
    async def _filters_or_error(ws: ServerConnection, msg: dict) -> dict | None:
        """Return the optional ``filters`` object, or None after sending the type error."""
        filters = msg.get("filters") or {}
        if isinstance(filters, dict):
            return filters
        await _send(
            ws,
            {
                "type": "error",
                "message": "Field 'filters' must be an object",
                "field": "filters",
            },
        )
        return None

    @staticmethod
    async def _send_invalid_request(ws: ServerConnection, error: Exception) -> None:
        """Send the ``invalid_request`` error for a malformed node-history query."""
        await _send(ws, {"type": "error", "code": "invalid_request", "message": str(error)})

    async def _handle_node_history_analytics(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-112 AC-001/AC-002: aggregates and time series of a node's filtered executions."""
        if await self._missing_required_field(ws, msg, ("project_id", "identity")):
            return
        filters = await self._filters_or_error(ws, msg)
        if filters is None:
            return
        try:
            analytics = await asyncio.to_thread(
                self._run_monitor.node_analytics, msg["project_id"], msg["identity"], filters
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "node_history_analytics", **analytics})

    async def _handle_node_history_compare(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-112 AC-003: side-by-side comparison of two definition hashes."""
        if await self._missing_required_field(
            ws, msg, ("project_id", "identity", "hash_a", "hash_b")
        ):
            return
        filters = await self._filters_or_error(ws, msg)
        if filters is None:
            return
        try:
            comparison = await asyncio.to_thread(
                self._run_monitor.compare_node_definitions,
                msg["project_id"],
                msg["identity"],
                msg["hash_a"],
                msg["hash_b"],
                filters,
                msg.get("min_sample"),
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "node_history_comparison", **comparison})

    async def _handle_node_history_replay(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-108 AC-001: replay one recorded execution, original or patched.

        A refusal or a validation failure replies with the error and creates no
        run and no comparison row.
        """
        if await self._missing_required_field(ws, msg, ("project_id", "node_run_id")):
            return
        try:
            prepared = await asyncio.to_thread(
                self._run_monitor.prepare_node_replay,
                msg["project_id"],
                msg["node_run_id"],
                msg.get("samples"),
                msg.get("patch"),
            )
        except ReplayLaunchError as error:
            frame = {"type": "error", "code": error.code, "message": error.message}
            if error.field is not None:
                frame["field"] = error.field
            await _send(ws, frame)
            return
        try:
            reply, worker_command = await asyncio.to_thread(
                self._run_monitor.start_node_replay, prepared
            )
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        asyncio.create_task(
            self._runner.run_replay(prepared.pipeline_id, reply["replay_run_id"], worker_command)
        )
        await _send(ws, {"type": "node_history_replay", **reply})

    async def _handle_node_history_replay_comparison_get(
        self, ws: ServerConnection, msg: dict
    ) -> None:
        """REQ-PIPELINE-108 AC-004: one stored replay comparison with its source execution."""
        if await self._missing_required_field(ws, msg, ("project_id", "comparison_id")):
            return
        comparison = await asyncio.to_thread(
            self._run_monitor.get_replay_comparison, msg["project_id"], msg["comparison_id"]
        )
        if comparison is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Replay comparison not found: {msg['comparison_id']!r}",
                },
            )
            return
        source = await asyncio.to_thread(
            self._run_monitor.get_node_history_execution,
            msg["project_id"],
            comparison["source_node_run_id"],
        )
        await _send(
            ws, {"type": "node_history_replay_comparison", **comparison, "source_execution": source}
        )

    async def _handle_node_history_replay_comparisons_list(
        self, ws: ServerConnection, msg: dict
    ) -> None:
        """REQ-PIPELINE-108 AC-004: a node identity's stored comparisons, optionally for a hash pair."""
        if await self._missing_required_field(ws, msg, ("project_id", "identity")):
            return
        comparisons = await asyncio.to_thread(
            self._run_monitor.list_replay_comparisons,
            msg["project_id"],
            msg["identity"],
            msg.get("hash_a"),
            msg.get("hash_b"),
        )
        await _send(
            ws,
            {
                "type": "node_history_replay_comparisons",
                "node_identity": msg["identity"],
                "comparisons": comparisons,
            },
        )

    async def _handle_pipeline_analytics_rollup(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-112 AC-004: per-pipeline node ranking across every sub-run depth."""
        if await self._missing_required_field(ws, msg, ("project_id", "pipeline_id")):
            return
        try:
            rollup = await asyncio.to_thread(
                self._run_monitor.pipeline_rollup,
                msg["project_id"],
                msg["pipeline_id"],
                msg.get("started_after"),
                msg.get("started_before"),
                msg.get("sort_by"),
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "pipeline_analytics_rollup", **rollup})

    async def _handle_pipeline_audit_get(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-151: audit of a pipeline over its last runs; reads history, no model."""
        if await self._missing_required_field(ws, msg, ("project_id", "pipeline_id")):
            return
        try:
            audit = await asyncio.to_thread(
                self._run_monitor.pipeline_audit,
                msg["project_id"],
                msg["pipeline_id"],
                msg.get("last_runs"),
                msg.get("started_after"),
                msg.get("started_before"),
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, audit)

    async def _deep_audit_record_or_error(
        self, ws: ServerConnection, msg: dict
    ) -> tuple[DeepAuditService, dict] | None:
        """The service and stored plan a `deep_audit.get/approve` names, or None after the error."""
        outcome = None
        if await self._missing_required_field(ws, msg, ("project_id", "deep_audit_id")):
            pass
        elif self._deep_audit_service is None:
            await _send(
                ws,
                {"type": "error", "code": "unavailable", "message": "deep audit is not available"},
            )
        else:
            record = await self._deep_audit_service.get(msg["deep_audit_id"])
            if record is None or record["project_id"] != msg["project_id"]:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "invalid_request",
                        "message": "no such deep-audit plan",
                        "field": "deep_audit_id",
                    },
                )
            else:
                outcome = (self._deep_audit_service, record)
        return outcome

    @staticmethod
    async def _send_argument_refusal(
        ws: ServerConnection,
        error: DeepAuditPlanError
        | DeepAuditApprovalError
        | AuditPatchPlanError
        | AuditPatchApprovalError,
    ) -> None:
        """Answer a request whose argument `error.field` was refused."""
        await _send(
            ws,
            {
                "type": "error",
                "code": "invalid_request",
                "message": str(error),
                "field": error.field,
            },
        )

    async def _handle_deep_audit_plan(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-152: propose a deep-audit plan; reads history, calls no model."""
        if await self._missing_required_field(ws, msg, ("project_id", "pipeline_id")):
            return
        if self._deep_audit_service is None:
            await _send(
                ws,
                {"type": "error", "code": "unavailable", "message": "deep audit is not available"},
            )
            return
        try:
            record = await self._deep_audit_service.plan(
                msg["project_id"],
                msg["pipeline_id"],
                nodes=msg.get("nodes"),
                suspects=bool(msg.get("suspects")),
                rejudge=msg.get("rejudge"),
                last_runs=msg.get("last_runs"),
            )
        except DeepAuditPlanError as error:
            await self._send_argument_refusal(ws, error)
            return
        except (NodeHistoryQueryError, AuditorUnavailableError) as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "deep_audit_plan", "plan": record})

    async def _handle_deep_audit_approve(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-152: approve a proposed plan, the one call that spends tokens."""
        found = await self._deep_audit_record_or_error(ws, msg)
        if found is None:
            return
        service, _record = found
        try:
            outcome = await service.approve(
                msg["deep_audit_id"], drop=msg.get("drop"), cap_tokens=msg.get("cap_tokens")
            )
        except DeepAuditApprovalError as error:
            await self._send_argument_refusal(ws, error)
            return
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        except AuditorUnavailableError as error:
            await _send(ws, {"type": "error", "code": "unavailable", "message": str(error)})
            return
        await _send(
            ws, {"type": "deep_audit_approval", "status": outcome.status, "plan": outcome.plan}
        )

    async def _handle_deep_audit_get(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-152: a stored plan with its measured cost, verdicts and coverage."""
        found = await self._deep_audit_record_or_error(ws, msg)
        if found is not None:
            await _send(ws, {"type": "deep_audit", "deep_audit": found[1]})

    async def _handle_deep_audit_list(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-UI-138: a pipeline's deep audits and standing deep verdicts; starts nothing."""
        if await self._missing_required_field(ws, msg, ("project_id", "pipeline_id")):
            return
        if self._deep_audit_service is None:
            await _send(
                ws,
                {"type": "error", "code": "unavailable", "message": "deep audit is not available"},
            )
            return
        try:
            listing = await self._deep_audit_service.list_for_pipeline(
                msg["project_id"], msg["pipeline_id"], msg.get("limit")
            )
        except NodeHistoryQueryError as error:
            await self._send_invalid_request(ws, error)
            return
        await _send(ws, {"type": "deep_audit_list", **listing})

    async def _audit_patch_service_or_error(
        self, ws: ServerConnection, msg: dict, required: tuple[str, ...]
    ) -> AuditPatchService | None:
        """The service, once the required ids are given as text; None after the error."""
        service = None
        if not await self._missing_required_field(ws, msg, required):
            malformed = next((name for name in required if not isinstance(msg[name], str)), None)
            if malformed is not None:
                await self._send_argument_refusal(
                    ws, AuditPatchPlanError(malformed, f"{malformed} is a string")
                )
            elif self._audit_patch_service is None:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "unavailable",
                        "message": "audit patching is not available",
                    },
                )
            else:
                service = self._audit_patch_service
        return service

    async def _audit_patch_plan_or_error(
        self, ws: ServerConnection, msg: dict
    ) -> tuple[AuditPatchService, dict] | None:
        """The service and stored plan an `audit_patches.get/approve` names, or None after the error."""
        outcome = None
        service = await self._audit_patch_service_or_error(ws, msg, ("project_id", "plan_id"))
        if service is not None:
            record = await service.get(msg["plan_id"])
            if record is None or record["project_id"] != msg["project_id"]:
                await self._send_argument_refusal(
                    ws, AuditPatchPlanError("plan_id", "no such audit-patch plan")
                )
            else:
                outcome = (service, record)
        return outcome

    async def _handle_audit_patches_plan(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-109: propose a patch plan for chosen findings; calls no model."""
        service = await self._audit_patch_service_or_error(ws, msg, ("project_id", "deep_audit_id"))
        if service is None:
            return
        try:
            record = await service.plan(
                msg["project_id"], msg["deep_audit_id"], msg.get("verdict_ids")
            )
        except AuditPatchPlanError as error:
            await self._send_argument_refusal(ws, error)
            return
        await _send(ws, {"type": "audit_patch_plan", "plan": record})

    async def _handle_audit_patches_approve(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-109: approve a proposed patch plan, the one call that spends tokens."""
        found = await self._audit_patch_plan_or_error(ws, msg)
        if found is None:
            return
        service, _record = found
        try:
            running = await service.approve(
                msg["plan_id"], drop=msg.get("drop"), cap_tokens=msg.get("cap_tokens")
            )
        except AuditPatchApprovalError as error:
            await self._send_argument_refusal(ws, error)
            return
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        except PackRunUnavailableError as error:
            await _send(ws, {"type": "error", "code": "unavailable", "message": str(error)})
            return
        await _send(ws, {"type": "audit_patch_approval", "plan": running})

    async def _handle_audit_patches_get(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-109: a stored patch plan with its patches."""
        found = await self._audit_patch_plan_or_error(ws, msg)
        if found is not None:
            await _send(ws, {"type": "audit_patch_plan", "plan": found[1]})

    async def _handle_audit_patches_list(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-109: the patches of one deep audit or of one run; starts nothing."""
        service = await self._audit_patch_service_or_error(ws, msg, ("project_id",))
        if service is None:
            return
        sources = {name: msg.get(name) for name in ("deep_audit_id", "run_id")}
        given = [name for name, value in sources.items() if value is not None]
        if len(given) != 1:
            error = AuditPatchPlanError(
                given[-1] if given else "deep_audit_id",
                "name exactly one of deep_audit_id and run_id",
            )
            await self._send_argument_refusal(ws, error)
            return
        if not isinstance(sources[given[0]], str):
            await self._send_argument_refusal(
                ws, AuditPatchPlanError(given[0], f"{given[0]} is a string")
            )
            return
        entries = await service.list_patches(msg["project_id"], **sources)
        await _send(ws, {"type": "audit_patches_list", **sources, "audit_patches": entries})

    async def _handle_node_history_storage(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-SERVER-039 AC-006: effective cap and current size of the history store."""
        if not msg.get("project_id"):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        report = await asyncio.to_thread(self._run_monitor.node_history_storage)
        await _send(ws, {"type": "node_history_storage", **report})

    async def _handle_runs_interactions(self, ws: ServerConnection, msg: dict) -> None:
        """REQ-PIPELINE-090 AC-006: the ordered per-turn timeline of one node invocation."""
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        node_id = msg.get("node_id")
        for field_name, value in (
            ("run_id", run_id),
            ("project_id", project_id),
            ("node_id", node_id),
        ):
            if not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Missing required field: {field_name}",
                        "field": field_name,
                    },
                )
                return
        attempt = msg.get("attempt")
        if attempt is not None and (not isinstance(attempt, int) or isinstance(attempt, bool)):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Field 'attempt' must be an integer when present",
                    "field": "attempt",
                },
            )
            return
        interactions = await asyncio.to_thread(
            self._run_monitor.get_run_interactions, run_id, project_id, node_id, attempt
        )
        if interactions is None:
            await _send(
                ws, {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"}
            )
            return
        await _send(ws, {"type": "run_interactions", **interactions})

    async def _handle_runs_dag(self, ws: ServerConnection, msg: dict) -> None:
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {"type": "error", "message": "Missing required field: run_id", "field": "run_id"},
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        variable_scope = msg.get("variable_scope")
        try:
            dag = await asyncio.to_thread(
                self._run_monitor.get_dag_with_states, run_id, project_id, variable_scope
            )
        except ScopeNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "scope_not_found",
                    "message": f"Sub-run scope not found: {variable_scope!r}",
                    "variable_scope": variable_scope,
                },
            )
            return
        if dag is None:
            await _send(
                ws, {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"}
            )
            return
        # AC-004 / resolved OQ-3: runs.dag is served entirely from the SQLite DAG
        # snapshot captured at registration (and refreshed on pipeline.write).
        # The request path performs no filesystem read of the pipeline YAML, and
        # a historical run always renders against the DAG it actually executed.
        await _send(ws, {"type": "run_dag", "dag": dag})

    # ------------------------------------------------------------------
    # REQ-SERVER-028: incident list/resolve API
    # ------------------------------------------------------------------

    async def _handle_incidents_list(self, ws: ServerConnection, msg: dict) -> None:
        """List incidents from the engine state store, optionally filtered.

        Filters: `run_id`, `pipeline_id`, and `resolved` (boolean). With
        `include_sub_runs` (boolean, default false) the `run_id` filter also
        admits the incidents of the run's nested sub-pipeline runs, which the
        engine stores under a scoped run id beneath the run's own. Reads the
        engine-owned incidents table directly — the same way run state is
        surfaced — with no server-side copy.
        """
        for boolean_field in ("resolved", "include_sub_runs"):
            value = msg.get(boolean_field)
            if value is not None and not isinstance(value, bool):
                await _send(
                    ws,
                    {
                        "type": "error",
                        "message": f"Field '{boolean_field}' must be a boolean when present",
                        "field": boolean_field,
                    },
                )
                return
        resolved = msg.get("resolved")
        project_id = msg.get("project_id")
        if project_id is not None and not isinstance(project_id, str):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Field 'project_id' must be a string when present",
                    "field": "project_id",
                },
            )
            return
        incidents = await asyncio.to_thread(
            self._run_monitor.list_incidents,
            msg.get("run_id"),
            msg.get("pipeline_id"),
            resolved,
            bool(msg.get("include_sub_runs")),
            project_id,
        )
        await _send(
            ws,
            {
                "type": "incidents_list",
                "incidents": [_incident_to_wire(i) for i in incidents],
            },
        )

    async def _handle_incidents_resolve(self, ws: ServerConnection, msg: dict) -> None:
        """Mark one incident resolved — one action per distinct incident.

        bug-005: the incidents surface uses one naming scheme, mirroring the
        sibling runs feature — dot-namespaced requests (`incidents.list`,
        `incidents.resolve`) with snake_case response/event types
        (`incidents_list`, `incident_resolved`, `incident_created`).
        """
        incident_id = msg.get("incident_id")
        if not isinstance(incident_id, int):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: incident_id",
                    "field": "incident_id",
                },
            )
            return
        project_id = msg.get("project_id")
        if project_id is not None and not isinstance(project_id, str):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Field 'project_id' must be a string when present",
                    "field": "project_id",
                },
            )
            return
        in_scope = project_id is None or await asyncio.to_thread(
            self._run_monitor.incident_belongs_to_project, incident_id, project_id
        )
        updated = in_scope and await asyncio.to_thread(
            self._run_monitor.resolve_incident, incident_id
        )
        if not updated:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Incident not found: {incident_id!r}",
                },
            )
            return
        incident = await asyncio.to_thread(self._run_monitor.get_incident, incident_id)
        await _send(
            ws,
            {
                "type": "incident_resolved",
                "incident": _incident_to_wire(incident),
            },
        )

    async def _handle_incidents_resolve_many(self, ws: ServerConnection, msg: dict) -> None:
        """Mark the named incidents of one project resolved in one step.

        The caller names the incidents it shows instead of asking for "all", so a failure
        recorded in the meantime is never closed unseen.
        """
        project_id = msg.get("project_id")
        incident_ids = msg.get("incident_ids")
        invalid_field = None
        if not isinstance(project_id, str) or not project_id:
            invalid_field = "project_id"
        elif not isinstance(incident_ids, list) or not all(
            type(incident_id) is int for incident_id in incident_ids
        ):
            invalid_field = "incident_ids"
        if invalid_field is not None:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Missing or invalid required field: {invalid_field}",
                    "field": invalid_field,
                },
            )
            return
        resolved_ids = await asyncio.to_thread(
            self._run_monitor.resolve_project_incidents, incident_ids, project_id
        )
        await _send(ws, {"type": "incidents_resolved", "incident_ids": resolved_ids})

    # ------------------------------------------------------------------
    # REQ-SERVER-002 AC-007: Subscription management
    # ------------------------------------------------------------------

    async def _handle_runs_subscribe(self, ws: ServerConnection, msg: dict) -> None:
        scope = msg.get("scope")
        scope_id = msg.get("scope_id")
        if scope not in ("project", "pipeline", "run"):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "scope must be 'project', 'pipeline', or 'run'",
                    "field": "scope",
                },
            )
            return
        if not scope_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: scope_id",
                    "field": "scope_id",
                },
            )
            return

        reply = {"type": "runs_subscribed", "scope": scope, "scope_id": scope_id}
        if scope == "project":
            # Per-project visibility allowlist (AC-002/AC-004): scoped
            # explicitly to "project" scope, matching AC-002's wording
            # ("project-scoped runs.subscribe"); pipeline/run scope
            # subscriptions are unaffected.
            denial = await self._authorize_project_visibility(
                ws, self._authenticated.get(ws), scope_id
            )
            if denial is not None:
                await _send(ws, denial)
                return
            self._project_subs.setdefault(scope_id, set()).add(ws)
        elif scope == "pipeline":
            self._pipeline_subs.setdefault(scope_id, set()).add(ws)
        else:
            # Resolved before subscribing, so no push overtakes the reply.
            reply["can_answer"] = await self._may_answer_run(ws, scope_id)
            self._run_subs.setdefault(scope_id, set()).add(ws)

        await _send(ws, reply)

        # REQ-UI-044 FB-001: replay outstanding HITL items for run-scope
        # subscribers. The HitlPoller-driven `hitl.pending` broadcasts fire
        # exactly once per item, when the row first becomes `pending`. A
        # client that subscribes *after* that broadcast (e.g. the launcher
        # navigates to the monitor a few hundred ms after the engine has
        # already paused at the first HITL gate) would otherwise stay stuck
        # at "Loading prompt…" forever — `hitlPendingItems` is empty so
        # `ensureHitlPromptFetched` bails out and never sends `hitl.get`.
        # The replay is a server push like any other, so it passes through the
        # same egress check rather than relying on the subscribe
        # request having been authorized a moment earlier.
        if scope == "run" and await self._connection_may_read_scope(
            ws, await self._scope_for_run(scope_id)
        ):
            await self._replay_run_state_for_run(ws, scope_id)
            await self._replay_node_run_states_for_run(ws, scope_id)
            await self._replay_output_chunks_for_run(ws, scope_id)
            await self._replay_pending_hitl_items_for_run(ws, scope_id)

    async def _send_replay_event(self, ws: ServerConnection, event: dict) -> bool:
        """Send one replayed event, unless the session of *ws* has ended.

        Being signed in is enough: a connection handles its messages one after another,
        so nobody can sign in on it during its own replay.
        """
        signed_in = ws in self._authenticated
        if signed_in:
            await _send(ws, event)
        return signed_in

    async def _replay_run_state_for_run(
        self,
        ws: ServerConnection,
        run_id: str,
    ) -> None:
        """Replay the run's current run-level state to a new run-scope subscriber.

        The poll loop emits `run_state_changed` only on a detected *change*
        against the run-scope cache. A run that reached a terminal status before
        the subscription landed would otherwise never produce another change, so
        a CLI blocking on the terminal event would hang until its timeout. This
        replay closes that window symmetrically with the HITL-item replay below:
        the current state is pushed once on subscribe regardless of change
        detection.
        """
        state = await asyncio.to_thread(self._run_monitor.get_run_state, run_id)
        if state is None:
            return
        self._known_run_states_run[run_id] = state["status"]
        await self._send_replay_event(
            ws,
            {
                "type": "run_state_changed",
                "pipeline_id": state["pipeline_id"],
                "run_id": run_id,
                "run_number": state.get("run_number"),
                "status": state["status"],
                "failure_reason": state["failure_reason"],
                "failure_kind": state.get("failure_kind"),
                "end_status": state.get("end_status"),
                "end_message": state.get("end_message"),
                "started_at": state.get("started_at"),
                "ended_at": state.get("ended_at"),
            },
        )

    async def _replay_node_run_states_for_run(
        self,
        ws: ServerConnection,
        run_id: str,
    ) -> None:
        """Replay current node-run states to a new run-scope subscriber.

        Mirrors the poll-loop node-run push so a client that subscribes after a
        node has already transitioned still sees its progress, rather than only
        future transitions.

        Every row is replayed, including sub-scoped ones, each tagged with its
        `variable_scope` — see the poll loop for why the boundary travels as a
        tag rather than a server-side drop (AC-010, bug-016).
        """
        current = await asyncio.to_thread(self._run_monitor.list_run_node_run_states, run_id)
        if not current:
            return
        name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
        for entry in current:
            nr_id = entry["id"]
            node_id = entry["node_id"]
            short_id = entry.get("short_id") or node_id
            status = entry["status"]
            # Replay is a per-subscriber catch-up `_send` to the newly-joined
            # ws only. It must NOT write `_known_node_run_states`, which is the
            # poll loop's broadcast-dedup cache: stamping a node's current
            # status here makes the next poll cycle treat the still-in-flight
            # running->completed transition as already-seen and skip the
            # broadcast to clients that subscribed BEFORE the transition. The
            # node then stays `running` in those already-open monitors even
            # though it completed (bug-008).
            #
            # `failure_reason` and `elapsed_seconds` are attempt-scoped: a
            # newly-subscribing client sees the CURRENT attempt's values
            # (whatever `node_runs` holds right now for this row), never a
            # stale prior attempt's, because each attempt gets its own
            # `node_runs` row and this replay reads the current one.
            # `usage`/`served_model` (REQ-PIPELINE-076) are attempt-scoped the
            # same way.
            if not await self._send_replay_event(
                ws,
                {
                    "type": "node_run_state_changed",
                    "run_id": run_id,
                    "node_run_id": nr_id,
                    "node_id": node_id,
                    "short_id": short_id,
                    "node_name": _display_node_name(
                        name_map, short_id, entry.get("variable_scope"), run_id
                    ),
                    "status": status,
                    **_batch_submitted_at_member(entry),
                    "variable_scope": entry.get("variable_scope"),
                    # REQ-BUG-021: the fan-out branch this row belongs to.
                    "item_key": entry.get("item_key"),
                    "failure_reason": entry.get("failure_reason"),
                    "elapsed_seconds": compute_elapsed_seconds(
                        entry.get("start_timestamp"), entry.get("end_timestamp")
                    ),
                    # REQ-UI-114: a subscriber joining mid-recovery sees the
                    # current Agent Watchdog attempt counter at once.
                    "recovery": entry.get("recovery"),
                    "usage": usage_object_from_node_run_state(entry, entry.get("ledger_rows")),
                    # REQ-PIPELINE-082 AC-004: per-attempt invocation count and
                    # breakdown, mirroring `runs.get`'s node-run shape.
                    "invocation_count": len(entry.get("ledger_rows") or []),
                    "invocations": [invocation_summary(r) for r in entry.get("ledger_rows") or []],
                    "served_model": entry.get("served_model"),
                },
            ):
                return

    async def _replay_output_chunks_for_run(
        self,
        ws: ServerConnection,
        run_id: str,
    ) -> None:
        """Replay persisted agent output chunks to a new run-scope subscriber.

        A client that subscribes mid-run or after completion still receives the
        full reasoning/tool-call stream (AC-005). Like the node-run-state replay,
        this is a per-subscriber `_send` and must NOT touch the poll loop's
        `_known_output_chunk_seq` dedup cache, so clients that subscribed before
        a later chunk still get that chunk broadcast.
        """
        chunks = await asyncio.to_thread(self._run_monitor.list_output_chunks_for_run, run_id)
        if not chunks:
            return
        states = await asyncio.to_thread(self._run_monitor.list_run_node_run_states, run_id)
        # Every row, including sub-scoped ones — see `_broadcast_new_output_chunks`
        # for why the boundary travels as a `variable_scope` tag on the frame
        # instead of as a server-side drop (AC-010, bug-015).
        node_runs_by_id = {entry["id"]: entry for entry in states}
        for chunk in chunks:
            node_run_id = chunk["node_run_id"]
            node_run = node_runs_by_id.get(node_run_id) or {}
            node_id = node_run.get("short_id") or node_run.get("node_id") or node_run_id
            if not await self._send_replay_event(
                ws,
                {
                    "type": "node.output_chunk",
                    "run_id": run_id,
                    "node_id": node_id,
                    "node_run_id": node_run_id,
                    "seq": chunk["seq"],
                    "stream": chunk["stream"],
                    "content": chunk["content"],
                    "variable_scope": node_run.get("variable_scope"),
                },
            ):
                return

    async def _replay_pending_hitl_items_for_run(
        self,
        ws: ServerConnection,
        run_id: str,
    ) -> None:
        items = await asyncio.to_thread(self._store.list_pending_hitl_items)
        for item in items:
            if item.run_id != run_id:
                continue
            short_id = (
                await asyncio.to_thread(
                    self._run_monitor.get_short_id_for_node_run, item.node_run_id
                )
                if item.node_run_id
                else None
            )
            # REQ-PIPELINE-030 AC-010 / bug-022: tag the replayed item with its
            # node run's boundary scope, exactly as the live broadcast in
            # `core._on_hitl_items` does. This replay is the frame that hits a
            # freshly-opened thread's identity window, so it is precisely the
            # one that needs the discriminator.
            variable_scope = (
                await asyncio.to_thread(
                    self._run_monitor.get_variable_scope_for_node_run, item.node_run_id
                )
                if item.node_run_id
                else None
            )
            if not await self._send_replay_event(
                ws,
                {
                    "type": "hitl.pending",
                    "run_id": item.run_id,
                    "node_id": short_id,
                    "short_id": short_id,
                    "node_run_id": item.node_run_id,
                    "node_label": item.node_label,
                    "turn_index": item.turn_index,
                    "created_at": item.created_at,
                    "variable_scope": variable_scope,
                },
            ):
                return

    async def _handle_runs_unsubscribe(self, ws: ServerConnection, msg: dict) -> None:
        scope = msg.get("scope")
        scope_id = msg.get("scope_id")
        if scope not in ("project", "pipeline", "run"):
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "scope must be 'project', 'pipeline', or 'run'",
                    "field": "scope",
                },
            )
            return
        if not scope_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: scope_id",
                    "field": "scope_id",
                },
            )
            return

        subs_dict = {
            "project": self._project_subs,
            "pipeline": self._pipeline_subs,
            "run": self._run_subs,
        }[scope]
        subscriber_set = subs_dict.get(scope_id)
        if subscriber_set is not None:
            subscriber_set.discard(ws)
            if not subscriber_set:
                del subs_dict[scope_id]
        self._prune_known_states()
        await _send(ws, {"type": "runs_unsubscribed", "scope": scope, "scope_id": scope_id})

    # ------------------------------------------------------------------
    # Pack-provided client-facing capabilities
    #
    # One generic verb family serves every capability any pack declares. The
    # platform contributes transport, addressing and governance; the pack
    # contributes the logic. Nothing in this section knows what a capability
    # computes, which is what makes adding one a pack change rather than a
    # server change.
    # ------------------------------------------------------------------

    def _pack_subscription_key(self, project_id: str, pack: str, capability: str) -> str:
        """Compose the subscription key for one capability in one workspace.

        The project leads so the key's authorization scope is recoverable by a
        string split. Subscribers of the same capability *and* scope share one
        key, which is what makes a detected change cost one handler invocation
        no matter how many clients are watching.
        """
        return f"{project_id}|{pack}|{capability}"

    async def _scope_for_pack_key(self, key: str) -> str:
        """A pack subscription key carries its workspace scope in its first segment."""
        return key.split("|", 1)[0]

    @staticmethod
    def _capability_subject(pack: str, capability: str) -> str:
        """Name a capability for a log line that must identify whose code it is."""
        return f"capability {capability!r} of pack {pack!r}"

    async def _resolve_capability_request(
        self, ws: ServerConnection, msg: dict, verb: str
    ) -> tuple[str, str, str, Path, PackCapability] | None:
        """Validate one pack-capability request and resolve what it addresses.

        Returns ``(project_id, pack, capability_name, workspace_root,
        declaration)``, or ``None`` when the request was rejected -- in which
        case a structured error has already been sent.

        Addressing is validated against the pack's *declaration*, so a request
        naming a capability the pack does not declare is refused here and never
        reaches an invocation. The declaration is re-read per request rather than
        cached: installing or upgrading a pack changes what it serves, and a
        cache would keep serving the previous release's capability set.
        """
        api_version = msg.get("api_version")
        if api_version is not None and api_version != PACK_CAPABILITY_API_VERSION:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "unsupported_api_version",
                    "message": (
                        f"This server implements pack capability API version "
                        f"{PACK_CAPABILITY_API_VERSION}; the request named {api_version!r}"
                    ),
                    "field": "api_version",
                    "api_version": PACK_CAPABILITY_API_VERSION,
                },
            )
            return None
        for field in ("project_id", "pack", "capability"):
            value = msg.get(field)
            if not isinstance(value, str) or not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "missing_field",
                        "message": f"Missing required field: {field}",
                        "field": field,
                    },
                )
                return None
        project_id = msg["project_id"]
        pack = msg["pack"]
        capability_name = msg["capability"]
        try:
            project = self._project_registry.get(project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Project not found: {project_id!r}",
                    "field": "project_id",
                },
            )
            return None
        workspace_root = Path(project.workspace_path)
        try:
            declared = await self._run_pack_blocking(
                partial(load_pack_capabilities, workspace_root, pack)
            )
        except CapabilityDeclarationError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_declaration",
                    "message": str(exc),
                },
            )
            return None
        capability = find_pack_capability(declared, capability_name)
        if capability is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "capability_not_declared",
                    "message": (
                        f"Pack {pack!r} declares no capability {capability_name!r} in "
                        f"project {project_id!r}"
                    ),
                    "field": "capability",
                },
            )
            return None
        if verb == "pack.query" and capability.kind is not CapabilityKind.QUERY:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "capability_kind_mismatch",
                    "message": (
                        f"Capability {capability_name!r} is a {capability.kind.value!r} "
                        "capability; invoke it with pack.subscribe"
                    ),
                    "field": "capability",
                },
            )
            return None
        if verb == "pack.subscribe" and capability.kind is not CapabilityKind.SUBSCRIBE:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "capability_kind_mismatch",
                    "message": (
                        f"Capability {capability_name!r} is a {capability.kind.value!r} "
                        "capability; invoke it with pack.query"
                    ),
                    "field": "capability",
                },
            )
            return None
        if not await self._accept_capability_params(ws, msg, verb):
            return None
        return project_id, pack, capability_name, workspace_root, capability

    async def _accept_capability_params(self, ws: ServerConnection, msg: dict, verb: str) -> bool:
        """Validate a request's ``params`` for *verb*, rejecting it on the wire if invalid.

        Validating here rather than in each handler is what makes the rejection
        happen before anything is registered or invoked: a malformed request must
        not leave a live subscription behind, and it must be refused with the
        documented ``invalid_params`` code rather than by the engine CLI further
        down, whose plain-text complaint carries no classification.

        A subscribe capability is parameterless by design. Its handler
        invocations are shared across every subscriber of the capability and
        scope, so a per-subscriber parameter could only ever be honoured for that
        subscriber's own snapshot and would be silently dropped from every update
        after it. Refusing the field keeps the promise that a snapshot and an
        update are the same frame produced the same way.
        """
        params = msg.get("params")
        if params is not None and not isinstance(params, dict):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_params",
                    "message": "params must be an object",
                    "field": "params",
                },
            )
            return False
        if verb == "pack.subscribe" and params:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_params",
                    "message": (
                        "A subscribe capability is parameterless: its handler result is "
                        "shared across every subscriber, so params cannot be honoured "
                        "beyond the initial snapshot"
                    ),
                    "field": "params",
                },
            )
            return False
        return True

    async def _invoke_capability(
        self,
        workspace_root: Path,
        pack: str,
        capability: str,
        params: dict,
        *,
        handler_timeout: int = DEFAULT_HANDLER_TIMEOUT_SECONDS,
    ) -> dict | CapabilityInvocationFailure:
        """Run one capability handler off the event loop, on the pack executor."""
        return await self._run_pack_blocking(
            partial(
                invoke_pack_capability,
                workspace_root,
                pack,
                capability,
                params,
                handler_timeout=handler_timeout,
            )
        )

    async def _run_pack_blocking(self, call: Callable[[], _PackResultT]) -> _PackResultT:
        """Run one blocking pack-related call on the dedicated pack executor.

        Everything the platform does on behalf of pack-provided code goes through
        here rather than through `asyncio.to_thread`, whose default executor the
        run-state poll loop and every store read share. A pack handler may hang
        for its whole budget and a pack-declared watch glob may walk an arbitrary
        tree, so both are confined to a pool of their own: platform pushes keep
        obtaining threads however much pack code is in flight.
        """
        return await asyncio.get_running_loop().run_in_executor(self._pack_executor, call)

    async def _handle_pack_query(self, ws: ServerConnection, msg: dict) -> None:
        """Serve one request/response invocation of a pack-declared capability."""
        resolved = await self._resolve_capability_request(ws, msg, "pack.query")
        if resolved is None:
            return
        project_id, pack, capability_name, workspace_root, _declaration = resolved
        # `params` was validated while the request was resolved, so it is an
        # object here or was refused before reaching any invocation.
        outcome = await self._invoke_capability(
            workspace_root, pack, capability_name, msg.get("params") or {}
        )
        if isinstance(outcome, CapabilityInvocationFailure):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": outcome.code,
                    "message": outcome.message,
                    "pack": pack,
                    "capability": capability_name,
                },
            )
            return
        await _send(
            ws,
            {
                "type": "pack.query.result",
                "api_version": PACK_CAPABILITY_API_VERSION,
                "project_id": project_id,
                "pack": pack,
                "capability": capability_name,
                "result": outcome["result"],
            },
        )

    async def _handle_pack_subscribe(self, ws: ServerConnection, msg: dict) -> None:
        """Register a live subscription and deliver its initial snapshot.

        The snapshot is produced by an ordinary handler invocation -- the same
        call every later update makes, with the same (empty) parameters -- so a
        subscriber's first frame and its later updates are produced identically
        and a client needs one code path for both.
        """
        resolved = await self._resolve_capability_request(ws, msg, "pack.subscribe")
        if resolved is None:
            return
        project_id, pack, capability_name, workspace_root, declaration = resolved
        key = self._pack_subscription_key(project_id, pack, capability_name)
        self._pack_subs.setdefault(key, set()).add(ws)
        # Baseline the watch immediately so the next poll compares against the
        # state the snapshot was taken from. Without this the first cycle would
        # always look like a change and re-push the snapshot the subscriber has
        # just been sent.
        #
        # The baseline belongs to the key, which is shared by every subscriber of
        # this capability and scope, so it is established only when the key is
        # new. Re-baselining on a joining subscriber would adopt the current
        # state as already-seen and silently swallow a change the existing
        # subscribers have not been pushed yet. `setdefault` rather than a plain
        # assignment because the fingerprint is computed off the loop: a second
        # subscriber may arrive across that await, and the first value wins.
        if key not in self._known_pack_watch_fingerprints:
            baseline = await self._run_pack_blocking(
                partial(
                    watch_fingerprint,
                    workspace_root,
                    declaration.watch,
                    self._capability_subject(pack, capability_name),
                )
            )
            self._known_pack_watch_fingerprints.setdefault(key, baseline)
        await _send(
            ws,
            {
                "type": "pack.subscribed",
                "api_version": PACK_CAPABILITY_API_VERSION,
                "project_id": project_id,
                "pack": pack,
                "capability": capability_name,
            },
        )
        # The snapshot is a server push, so it passes the same egress check every
        # other push does rather than riding on the subscribe request having
        # been authorized a moment earlier.
        if not await self._connection_may_read_scope(ws, project_id):
            return
        outcome = await self._invoke_capability(workspace_root, pack, capability_name, {})
        if isinstance(outcome, CapabilityInvocationFailure):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": outcome.code,
                    "message": outcome.message,
                    "pack": pack,
                    "capability": capability_name,
                },
            )
            return
        await _send(
            ws, self._pack_update_frame(project_id, pack, capability_name, outcome["result"])
        )

    async def _handle_pack_unsubscribe(self, ws: ServerConnection, msg: dict) -> None:
        """Drop one live subscription.

        Unsubscribing is deliberately tolerant of a capability the pack no
        longer declares: a pack upgraded underneath a subscriber must still be
        releasable, and refusing here would strand the registration. Only the
        addressing fields are validated.
        """
        for field in ("project_id", "pack", "capability"):
            value = msg.get(field)
            if not isinstance(value, str) or not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "missing_field",
                        "message": f"Missing required field: {field}",
                        "field": field,
                    },
                )
                return
        project_id = msg["project_id"]
        pack = msg["pack"]
        capability_name = msg["capability"]
        self._drop_pack_subscriber(
            self._pack_subscription_key(project_id, pack, capability_name), ws
        )
        await _send(
            ws,
            {
                "type": "pack.unsubscribed",
                "api_version": PACK_CAPABILITY_API_VERSION,
                "project_id": project_id,
                "pack": pack,
                "capability": capability_name,
            },
        )

    def _drop_pack_subscriber(self, key: str, ws: ServerConnection) -> None:
        """Remove one subscriber from *key*, forgetting the key once it empties.

        The watch baseline dies with the key rather than outliving it: a later
        subscriber must be baselined against the state its own snapshot was
        taken from, not against whatever the previous subscriber last saw.
        """
        subscribers = self._pack_subs.get(key)
        if subscribers is None:
            return
        subscribers.discard(ws)
        if not subscribers:
            del self._pack_subs[key]
            self._known_pack_watch_fingerprints.pop(key, None)
            self._pack_watch_failures.pop(key, None)

    def _pack_update_frame(
        self, project_id: str, pack: str, capability: str, result: object
    ) -> dict:
        """Build a pushed capability-update frame.

        ``project_id`` is on the frame because the egress filter resolves an
        event's workspace from the frame itself. Without it every update would
        resolve to the global scope and reach only a globally-granted add-on.
        """
        return {
            "type": "pack.update",
            "api_version": PACK_CAPABILITY_API_VERSION,
            "project_id": project_id,
            "pack": pack,
            "capability": capability,
            "result": result,
        }

    async def _check_pack_capability_watches(self) -> None:
        """Serve every subscription whose watch condition fired, concurrently.

        Subscriptions are evaluated side by side rather than one behind
        another. Each one runs pack-provided code, which the platform does not
        trust to return promptly, so serialising them would make every
        subscription wait out the slowest handler in the cycle. A key already
        being served is skipped instead of re-entered, which is what confines a
        hung handler to its own subscription.

        The in-flight claim is taken for the whole batch here, with no await
        between selecting the keys and claiming them, so two overlapping cycles
        can never both claim one key. It is *released* per key as that key's own
        coroutine finishes, never as a batch: releasing only after the slowest
        handler returned would keep every other key in this cycle marked
        in-flight for that handler's whole budget, so a later cycle would skip a
        fast capability whose watch had fired -- exactly the cross-subscription
        delay the guard exists to prevent.

        Failures are collected rather than raised: one capability's error must
        not abandon the rest of the sweep.
        """
        keys = [
            key
            for key, subscribers in list(self._pack_subs.items())
            if subscribers and key not in self._pack_watches_in_flight
        ]
        if not keys:
            return
        self._pack_watches_in_flight.update(keys)
        outcomes = await asyncio.gather(
            *(self._serve_one_pack_capability_watch(key) for key in keys),
            return_exceptions=True,
        )
        for key, outcome in zip(keys, outcomes):
            if isinstance(outcome, BaseException):
                _logger.warning(
                    "pack capability subscription %r failed to serve its watch: %s",
                    key,
                    outcome,
                )

    async def _serve_one_pack_capability_watch(self, key: str) -> None:
        """Serve one key's watch, releasing its in-flight claim when it alone finishes.

        The claim is taken by the caller before any await; this wrapper owns only
        the release, which is what makes the guard per subscription rather than
        per cycle.

        The watch ceiling is acquired here rather than around the invocation
        alone, because a serve makes three pack-provided blocking calls -- the
        declaration load, the fingerprint walk and the handler subprocess -- and
        all three draw on the same executor an interactive `pack.query` needs a
        worker from. Bounding only the middle one let an unbounded fan-out of
        walks hold every worker, so the reserve AM-003 describes was nominal.
        """
        try:
            async with self._pack_watch_slots:
                await self._check_one_pack_capability_watch(key)
        finally:
            self._pack_watches_in_flight.discard(key)

    async def _check_one_pack_capability_watch(self, key: str) -> None:
        """Push a fresh result to one subscription if its watch condition fired.

        One handler invocation per detected change, shared across all current
        subscribers of that capability and scope: the invocation sits outside
        the subscriber set, and the result is handed to the whole set at once.
        Ten clients watching one capability therefore cost exactly what one
        client costs.

        A key whose declaration has gone (its pack was uninstalled or upgraded
        to drop the capability) is dropped rather than retried forever.
        """
        registration = self._pack_subs.get(key)
        if not registration:
            return
        project_id, pack, capability_name = key.split("|", 2)
        resolved = await self._resolve_subscribed_capability(project_id, pack, capability_name)
        if resolved is None:
            self._pack_subs.pop(key, None)
            self._known_pack_watch_fingerprints.pop(key, None)
            self._pack_watch_failures.pop(key, None)
            return
        workspace_root, declaration = resolved
        fingerprint = await self._run_pack_blocking(
            partial(
                watch_fingerprint,
                workspace_root,
                declaration.watch,
                self._capability_subject(pack, capability_name),
            )
        )
        previous = self._known_pack_watch_fingerprints.get(key)
        if previous == fingerprint:
            return
        # Advance the baseline before invoking so a cycle overlapping this one
        # does not treat the same change as still pending, then roll it back if
        # the invocation fails: the watch budget is short precisely because the
        # next cycle retries, and a baseline left advanced over an unserved
        # change would drop that change permanently -- subscribers would stay
        # stale until some later, unrelated change happened to fire the watch.
        self._known_pack_watch_fingerprints[key] = fingerprint
        outcome = await self._invoke_capability(
            workspace_root,
            pack,
            capability_name,
            {},
            handler_timeout=WATCH_HANDLER_TIMEOUT_SECONDS,
        )
        if isinstance(outcome, CapabilityInvocationFailure):
            await self._record_failed_watch_serve(
                key,
                registration,
                previous,
                project_id,
                pack,
                capability_name,
                outcome,
            )
            return
        self._pack_watch_failures.pop(key, None)
        # Re-read the subscriber set: the invocation is an await, across which a
        # client may have unsubscribed or dropped.
        subscribers = self._pack_subs.get(key)
        if not subscribers:
            return
        await self._push_to_subscribers(
            subscribers,
            self._pack_update_frame(project_id, pack, capability_name, outcome["result"]),
        )

    async def _record_failed_watch_serve(
        self,
        key: str,
        registration: set[ServerConnection],
        previous: str | None,
        project_id: str,
        pack: str,
        capability_name: str,
        failure: CapabilityInvocationFailure,
    ) -> None:
        """Retry a failed watch serve, but only a bounded number of times.

        Rolling the baseline back re-detects the same change next cycle, which is
        what makes a transient failure recoverable. Left unbounded it is also a
        1 Hz retry loop for a handler that fails deterministically: the change is
        never served, yet every cycle spends a watch slot and a pack worker on it
        for the handler's whole budget, indefinitely.

        So the rollback stops after `_MAX_CONSECUTIVE_WATCH_FAILURES` consecutive
        attempts. The baseline is then left advanced -- the change is abandoned,
        deliberately -- and the subscribers are pushed an error frame, matching
        what the initial-snapshot path already does on the same failure. Without
        it a permanently broken capability is indistinguishable on the wire from
        one whose watch simply never fires.

        The count belongs to the registration that made the attempt, so it is
        recorded only while that registration is still the live one. Every
        teardown path pops the count with the subscriber set; writing it back
        for a key torn down across the invocation would leave an entry no
        per-key pop can reach, and hand the next subscriber of that key a retry
        budget already partly spent.
        """
        if self._pack_subs.get(key) is not registration:
            return
        attempts = self._pack_watch_failures.get(key, 0) + 1
        self._pack_watch_failures[key] = attempts
        _logger.warning(
            "pack capability %r of pack %r failed while serving a "
            "subscription update (attempt %d of %d): %s",
            capability_name,
            pack,
            attempts,
            _MAX_CONSECUTIVE_WATCH_FAILURES,
            failure.message,
        )
        if attempts < _MAX_CONSECUTIVE_WATCH_FAILURES:
            self._restore_watch_fingerprint(key, previous, registration)
            return
        # The budget is spent. Start the next detected change with a fresh one
        # rather than leaving this subscription permanently exhausted.
        self._pack_watch_failures.pop(key, None)
        _logger.warning(
            "pack capability %r of pack %r gave up on a watch-driven update "
            "after %d consecutive failures; notifying subscribers",
            capability_name,
            pack,
            _MAX_CONSECUTIVE_WATCH_FAILURES,
        )
        subscribers = self._pack_subs.get(key)
        if not subscribers:
            return
        await self._push_to_subscribers(
            subscribers,
            {
                "type": "error",
                "code": failure.code,
                "message": failure.message,
                "project_id": project_id,
                "pack": pack,
                "capability": capability_name,
            },
        )

    def _restore_watch_fingerprint(
        self,
        key: str,
        previous: str | None,
        registration: set[ServerConnection] | None = None,
    ) -> None:
        """Undo a baseline advance whose invocation never served the change.

        Only for the registration that made the advance. Presence of the key is
        not enough: unsubscribe, disconnect, logout and revocation teardown all
        drop the baseline along with the registration, and a fresh subscriber
        arriving across the invocation re-creates the key with a baseline of its
        own -- taken from the state its own snapshot was produced from. Restoring
        the old value over either one leaves a baseline that outlives its
        subscribers, and in the re-subscribe case pushes the new subscriber a
        duplicate of the snapshot it was just sent.

        The subscriber set object is the identity: `_drop_pack_subscriber`
        deletes the key when it empties, so a re-subscribe necessarily installs a
        different set.
        """
        current = self._pack_subs.get(key)
        if current is None or (registration is not None and current is not registration):
            return
        if previous is None:
            self._known_pack_watch_fingerprints.pop(key, None)
            return
        self._known_pack_watch_fingerprints[key] = previous

    async def _resolve_subscribed_capability(
        self, project_id: str, pack: str, capability_name: str
    ) -> tuple[Path, PackCapability] | None:
        """Re-resolve a subscribed capability's workspace and declaration.

        Returns ``None`` when the project, the pack or the declaration no longer
        supports the subscription, which the poll loop treats as a signal to
        drop it.
        """
        try:
            project = self._project_registry.get(project_id)
        except KeyError:
            return None
        workspace_root = Path(project.workspace_path)
        try:
            declared = await self._run_pack_blocking(
                partial(load_pack_capabilities, workspace_root, pack)
            )
        except CapabilityDeclarationError:
            return None
        capability = find_pack_capability(declared, capability_name)
        if capability is None or capability.watch is None:
            return None
        return workspace_root, capability

    async def _handle_runs_cancel(self, ws: ServerConnection, msg: dict) -> None:
        """Force-cancel a run, closing any open HITL turn.

        The client-facing cancellation verb in the ``runs.*`` family. It
        transitions the target run to the terminal ``cancelled`` status — the
        same status the cap policy uses for ``cancel_oldest`` — marks every open
        HITL turn for the run RESOLVED so no human-input item is left dangling,
        pushes a ``node_run_state_changed`` to run subscribers for each closed
        node, and replies ``runs.cancel_ok``. An unknown ``run_id`` returns a
        ``not_found`` error; a run already in a terminal status is a no-op
        success so a SIGINT racing the natural completion still acks cleanly.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        # Project-scope guard mirrors runs.get/runs.dag: a run that does not
        # belong to the given project is reported as not_found rather than
        # leaking its existence across projects.
        run = await asyncio.to_thread(self._run_monitor.get_run_with_node_runs, run_id, project_id)
        if run is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        if run["status"] in _TERMINAL_RUN_STATUSES:
            # Already terminal — no-op success. A cancel racing the run's
            # natural completion (or a duplicate signal) must not error.
            await _send(
                ws,
                {
                    "type": "runs.cancel_ok",
                    "run_id": run_id,
                    "status": run["status"],
                },
            )
            return

        # Record the terminal `cancelled` status BEFORE killing the child
        # (bug-003). Killing the engine child makes the runner worker thread's
        # `communicate()` see a non-zero exit and attempt a competing
        # `failed`/`subprocess_died` write on its own thread. Writing
        # `cancelled` first makes that racing write hit an already-terminal row,
        # where the first-terminal-write-wins guard on `transition_run` no-ops
        # it — so a deliberately-cancelled run never settles `failed`.
        await asyncio.to_thread(self._run_monitor.transition_run, run_id, "cancelled")
        # REQ-PIPELINE-131: a waiting run has no engine left to settle its parked batch nodes.
        await asyncio.to_thread(self._run_monitor.cancel_waiting_batch_node_runs, run_id)
        await asyncio.to_thread(cancel_open_batch_jobs, self._run_monitor, run_id)
        # REQ-SERVER-037: a run-paused node's process group is stopped
        # (SIGSTOP) and does not act on a subsequent SIGTERM/SIGKILL until it
        # is continued. Resume it here so termination is actually delivered.
        # A node with a `paused_nodes` row stays under debug.patch_and_resume's
        # control and is left alone.
        for node_run_summary in run["node_runs"]:
            if node_run_summary["status"] != "paused":
                continue
            node_run_id = node_run_summary["id"]
            if await asyncio.to_thread(self._run_monitor.get_paused_node_record, node_run_id):
                continue
            # `get_run_with_node_runs`'s summary rows carry no `pid`; refetch
            # the full row (`get_node_run`) for the one field this needs.
            full_node_run = await asyncio.to_thread(self._run_monitor.get_node_run, node_run_id)
            pid = full_node_run["pid"] if full_node_run is not None else None
            if pid is not None:
                await self._signal_node_process_group(pid, signal.SIGCONT)
        # Then tear down the live pipeline subprocess so it stops polling and
        # cannot mint a fresh `pending` HITL item before the turn close
        # (bug-002). The terminate blocks briefly while the child exits, so it
        # runs off the event loop.
        await asyncio.to_thread(self._runner.cancel_run, run_id)
        await self._close_open_hitl_turns_for_run(run_id)
        # A cancelled run is announced to the terminal listeners too (such as the
        # watchdog repair integration). A run a runner loop is driving is announced by
        # that loop once its engine process has stopped and its last node executions are
        # recorded. Only a run no loop is driving is announced here -- nothing else
        # would ever announce it.
        if not self._runner.is_driving(run_id):
            self._runner.notify_run_terminal(run_id)

        await _send(
            ws,
            {
                "type": "runs.cancel_ok",
                "run_id": run_id,
                "status": "cancelled",
            },
        )

    async def _handle_runs_pause(self, ws: ServerConnection, msg: dict) -> None:
        """Pause a run: stop dispatch, then suspend its running nodes.

        REQ-SERVER-037 AC-001/AC-002/AC-003. Writes `runs.status = "paused"`
        BEFORE suspending any node process, so the engine's own dispatch gate
        (which polls this same status) stops starting new nodes before any
        subprocess is signalled. A second suspension pass runs shortly after
        to catch a node spawned in the narrow window between the engine's
        gate check and this write. Idempotent: pausing an already-`paused`
        run is a no-op success, mirroring `runs.cancel`'s terminal-status
        no-op.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        run = await asyncio.to_thread(self._run_monitor.get_run_with_node_runs, run_id, project_id)
        if run is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        if run["status"] == "paused":
            await _send(
                ws,
                {
                    "type": "runs.pause_ok",
                    "run_id": run_id,
                    "status": "paused",
                    "suspended_node_run_ids": [],
                },
            )
            return
        if run["status"] != "running":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_status",
                    "message": f"Run status is {run['status']!r}, not 'running'",
                    "run_id": run_id,
                    "status": run["status"],
                },
            )
            return

        await asyncio.to_thread(self._run_monitor.transition_run, run_id, "paused")

        async def _suspend_running_nodes() -> list[str]:
            current = await asyncio.to_thread(
                self._run_monitor.get_run_with_node_runs, run_id, project_id
            )
            suspended: list[str] = []
            for node_run_summary in current["node_runs"]:
                # Only running nodes with a live pid are suspended: pid-less
                # agent_router/merge nodes finish in-process on their own, and a
                # hitl_needed node stays answerable while paused (AC-004), and a
                # recovering node (REQ-UI-114) is left to its Agent Watchdog.
                if node_run_summary["status"] != "running":
                    continue
                # `get_run_with_node_runs`'s summary rows carry no `pid`;
                # refetch the full row for `_suspend_running_node_run`.
                full_node_run = await asyncio.to_thread(
                    self._run_monitor.get_node_run, node_run_summary["id"]
                )
                if full_node_run is not None and await self._suspend_running_node_run(
                    full_node_run
                ):
                    suspended.append(node_run_summary["id"])
            return suspended

        suspended_node_run_ids = await _suspend_running_nodes()
        # Second pass: catches a node the engine dispatched in the window
        # between its gate check and the `paused` write above.
        await asyncio.sleep(0.2)
        suspended_node_run_ids.extend(await _suspend_running_nodes())

        await _send(
            ws,
            {
                "type": "runs.pause_ok",
                "run_id": run_id,
                "status": "paused",
                "suspended_node_run_ids": suspended_node_run_ids,
            },
        )

    async def _handle_runs_resume(self, ws: ServerConnection, msg: dict) -> None:
        """Resume a paused run: continue its suspended nodes, then dispatch.

        REQ-SERVER-037 AC-001/AC-002/AC-003. Resumes every node run in
        `paused` status with no `paused_nodes` row (a debug-paused node
        stays under `debug.patch_and_resume`'s control) BEFORE writing
        `runs.status = "running"`, so the engine's dispatch gate only
        releases once every already-running node is actually continued.
        Idempotent on an already-`running` run. When this runner instance has
        no engine child registered for the run at all -- the server restarted
        while it was paused -- delegates to
        `_respawn_paused_run_after_restart` instead: every non-terminal node
        run is reset to `cancelled` and the engine is respawned for the same
        `run_id`, which re-executes only the node that was actually in-flight
        at the moment of pause (REQ-SERVER-037 task-03). A resumed node whose
        recorded pid is gone despite the engine child itself being alive is a
        narrower, unexpected process death and is reported as
        `process_not_found`, leaving the run `paused`.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        if not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return

        run = await asyncio.to_thread(self._run_monitor.get_run_with_node_runs, run_id, project_id)
        if run is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        if run["status"] == "running":
            await _send(
                ws,
                {
                    "type": "runs.resume_ok",
                    "run_id": run_id,
                    "status": "running",
                    "resumed_node_run_ids": [],
                    "respawned": False,
                },
            )
            return
        if run["status"] != "paused":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_status",
                    "message": f"Run status is {run['status']!r}, not 'paused'",
                    "run_id": run_id,
                    "status": run["status"],
                },
            )
            return

        # REQ-SERVER-037 task-03: a server restart wipes this runner
        # instance's in-memory process registry, so nothing is registered for
        # the run even though it is still `paused` in SQLite. Tell that shape
        # apart from an in-lifetime pause (engine child still alive, just
        # SIGSTOPped) before trying to SIGCONT anything -- there is no live
        # process left to continue, and the frozen node that was mid-flight
        # at the moment of pause died with the server along with it.
        if not self._runner.has_live_process(run_id):
            await self._respawn_paused_run_after_restart(ws, run_id, run)
            return

        resumed_node_run_ids: list[str] = []
        for node_run_summary in run["node_runs"]:
            if node_run_summary["status"] != "paused":
                continue
            node_run_id = node_run_summary["id"]
            if await asyncio.to_thread(self._run_monitor.get_paused_node_record, node_run_id):
                continue
            # `get_run_with_node_runs`'s summary rows carry no `pid`; refetch
            # the full row for the one field this needs.
            full_node_run = await asyncio.to_thread(self._run_monitor.get_node_run, node_run_id)
            pid = full_node_run["pid"] if full_node_run is not None else None
            # Before the process continues: a step that ends right away is recorded by the engine,
            # and that record must not be overwritten.
            if not await self._move_node_run(node_run_id, "paused", "running"):
                continue
            if pid is None or not await self._signal_node_process_group(pid, signal.SIGCONT):
                if not await self._move_node_run(node_run_id, "running", "paused"):
                    # The step has ended; there is nothing left to continue.
                    continue
                # The engine child itself is registered live (the caller
                # already routed a restart -- no live process at all -- to
                # `_respawn_paused_run_after_restart` above), yet this one
                # node's recorded pid is gone: an unexpected process death
                # distinct from a restart. Surfacing it rather than silently
                # respawning keeps that distinction visible to the caller.
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "process_not_found",
                        "message": f"No live process for recorded pid {pid}",
                        "run_id": run_id,
                        "node_run_id": node_run_id,
                    },
                )
                return
            await self._push_node_run_state_changed(run_id, node_run_id, "running")
            resumed_node_run_ids.append(node_run_id)

        await asyncio.to_thread(self._run_monitor.transition_run, run_id, "running")

        await _send(
            ws,
            {
                "type": "runs.resume_ok",
                "run_id": run_id,
                "status": "running",
                "resumed_node_run_ids": resumed_node_run_ids,
                "respawned": False,
            },
        )

    async def _respawn_paused_run_after_restart(
        self, ws: ServerConnection, run_id: str, run: dict
    ) -> None:
        """Resume a paused run whose engine child died with a server restart.

        REQ-SERVER-037 task-03. `_handle_runs_resume` calls this once it has
        confirmed no engine child is registered for `run_id` in this runner
        instance. The frozen node process(es) that were mid-flight at the
        moment of pause died with the previous server lifetime and cannot be
        SIGCONTed back to life, so every non-terminal node run of the run
        (`running`, `hitl_needed`, or `paused` without a `paused_nodes` row --
        a debug-paused node stays under `debug.patch_and_resume`'s control and
        is left alone) is reset to `cancelled` with a clear failure_reason.
        The run itself is first written back to `running` (and to `paused` again when
        a reset fails, so it can be resumed later), and the engine is then
        respawned for the SAME `run_id`, the same way `_handle_runs_trigger`
        dispatches a fresh run. The engine's `--run-id` re-entry path skips
        every node whose `node_runs` row is already `completed` and restores
        its output from the variable snapshot, so nothing that finished
        before the pause re-executes -- only the node that was actually
        in-flight at the moment of pause does, because its process no longer
        exists. That is the only possible behaviour for a restart (unlike an
        in-lifetime pause/resume, where SIGCONT truly re-executes nothing),
        and it still satisfies AC-002's guarantee for the in-lifetime case.
        """
        # Before the node runs are reset, because a refusal must leave the paused run as it is.
        try:
            await asyncio.to_thread(self._run_monitor.respawn_paused_run, run_id)
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        try:
            await self._reset_interrupted_node_runs(run_id, run)
        except BaseException:
            # Also when the task is cancelled: a run that says `running` without an engine cannot
            # be resumed again, and an upgrade would wait for it.
            await asyncio.to_thread(self._run_monitor.transition_run, run_id, "paused")
            raise

        asyncio.create_task(
            self._runner.run(
                run["pipeline_id"],
                run_id=run_id,
                binding_profile=run.get("binding_profile"),
                **_run_level_control_kwargs(run),
            )
        )

        await _send(
            ws,
            {
                "type": "runs.resume_ok",
                "run_id": run_id,
                "status": "running",
                "resumed_node_run_ids": [],
                "respawned": True,
            },
        )

    async def _reset_interrupted_node_runs(self, run_id: str, run: dict) -> None:
        """Cancel the node runs of a paused run whose processes died with the server.

        After a failure halfway it can be called again: the node runs that are left are reset then.
        """
        reset_node_run_ids: set[str] = set()
        for node_run_summary in run["node_runs"]:
            status = node_run_summary["status"]
            node_run_id = node_run_summary["id"]
            # REQ-UI-114: a node under Agent Watchdog recovery was in flight
            # too; its recovery died with the engine, so it is reset alike.
            if status in ("running", "hitl_needed", "recovering"):
                reset_node_run_ids.add(node_run_id)
                continue
            if status == "paused" and not await asyncio.to_thread(
                self._run_monitor.get_paused_node_record, node_run_id
            ):
                reset_node_run_ids.add(node_run_id)

        # Close any open HITL turn on a node being reset BEFORE flipping its
        # node_run status, mirroring `runs.cancel`'s ordering: the HITL item
        # is marked RESOLVED and pushes its own `node_run_state_changed`, so
        # doing the plain status reset below first would mean this push
        # (with the more specific "cancelled" status the item-close performs)
        # races the reset's own push for the same node.
        await self._close_open_hitl_turns_for_run(run_id, node_run_ids=reset_node_run_ids)
        for node_run_id in reset_node_run_ids:
            await asyncio.to_thread(
                self._run_monitor.update_node_run_status,
                node_run_id,
                "cancelled",
                failure_reason=(
                    "interrupted by server restart while run was paused; re-executed on resume"
                ),
            )
            await self._push_node_run_state_changed(run_id, node_run_id, "cancelled")

    async def _handle_runs_continue(self, ws: ServerConnection, msg: dict) -> None:
        """Continue a `failed`, `cancelled` or `incomplete` run as a new run (REQ-PIPELINE-134, REQ-PIPELINE-136).

        The continuation is a new `runs` row linked to the source by
        `parent_run_id`; it reuses the recorded result of every node the platform
        can show is still valid and runs the rest. Refusals, in order:
        `invalid_status`, `superseded` (the chain went on and ended), `deep_audit_run` (the
        auditor run of a deep audit, whose plan closed with it), `audit_patch_run` (the same for
        the author and judging runs of an audit-patch plan), `worktree_locked`,
        `workspace_changed` (unless `accept_workspace_changes`) and
        `concurrency_cap_reached`, or `concurrency_key_held` when the source run is keyed
        (REQ-PIPELINE-140; such a run is never refused with `worktree_locked`). A request for a run whose continuation is
        pending, running or paused answers with that continuation, so a repeated
        or concurrent request starts one run. `dry_run` answers the plan, the
        workspace comparison and the settings comparison and creates nothing.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        for field, value in (("run_id", run_id), ("project_id", project_id)):
            if not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "missing_field",
                        "message": f"Missing required field: {field}",
                        "field": field,
                    },
                )
                return
        invalid = _runs_continue_input_error(msg)
        if invalid is not None:
            await _send(ws, {"type": "error", "code": "invalid_input", **invalid})
            return
        rerun: list[str] = list(msg.get("rerun") or [])
        dry_run = bool(msg.get("dry_run", False))
        accept = bool(msg.get("accept_workspace_changes", False))

        run = await asyncio.to_thread(self._run_monitor.get_run_with_node_runs, run_id, project_id)
        if run is None:
            await _send(
                ws,
                {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"},
            )
            return
        try:
            record = self._registry.get(run["pipeline_id"])
        except PipelineNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Pipeline not found: {run['pipeline_id']}",
                },
            )
            return
        if record.retired or record.quarantined:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_authorized" if record.quarantined else "not_found",
                    "message": record.retired_message
                    or f"Pipeline {record.id} cannot be run: it is retired or quarantined",
                },
            )
            return

        refusal = await self._runs_continue_chain_refusal(run_id)
        if refusal is not None:
            await self._send_continue_chain_answer(ws, run_id, refusal, record, rerun)
            return

        source = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
        workspace_record = await asyncio.to_thread(self._run_monitor.get_workspace_state, run_id)
        differences = await asyncio.to_thread(
            workspace_differences, workspace_record, source, record.workspace_path
        )
        plan, plan_unavailable = await asyncio.to_thread(
            compute_reuse_plan,
            self._run_monitor.db_path,
            record.workspace_path,
            record.pipeline_config,
            source,
            rerun,
        )
        from_state = bool(msg.get("from_state", False))
        caller_plan = parse_entry_plan(msg["entry_plan"]) if msg.get("entry_plan") else None
        derived: Any = None
        recorded_usable = not differences or accept
        if plan_unavailable is None and (recorded_usable or from_state or caller_plan is not None):
            try:
                derived = await asyncio.to_thread(
                    derive_for_continue,
                    self._run_monitor.db_path,
                    record.workspace_path,
                    record.pipeline_config,
                    source,
                    rerun,
                    caller_plan=caller_plan,
                    from_state=from_state,
                    use_recorded=recorded_usable,
                )
            except EntryPlanDerivationFailure as failure:
                await _send(ws, refusal_frame(failure))
                return
        if derived is not None and derived.refusal_code is not None:
            await _send(ws, refusal_frame(derived))
            return
        if dry_run:
            settings = await self._compare_continue_settings(record, source)
            frame = self._continue_ok_frame(
                run_id, None, plan, differences, plan_unavailable, settings, dry_run=True
            )
            self._add_entry_plan_fields(frame, derived)
            await _send(ws, frame)
            return

        if await self._answered_held_worktree(ws, run_id, source, record, rerun):
            return
        if differences and not accept:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "workspace_changed",
                    "message": describe_differences(differences),
                    "differences": differences,
                },
            )
            return

        # Before the row exists: a slow settings command delays the start, never the answer
        # about a run that already started.
        settings = await self._compare_continue_settings(record, source)
        # Again, because a settings command can take long enough for another run to take the worktree.
        if await self._answered_held_worktree(ws, run_id, source, record, rerun):
            return
        acceptance = None
        if differences:
            acceptance = json.dumps(
                {
                    "accepted_by": await self._review_deciding_identity(ws),
                    "accepted_at": datetime.now(timezone.utc).isoformat(),
                    "differences": differences,
                }
            )
        snapshot = await asyncio.to_thread(
            self._run_monitor.latest_snapshot_for_pipeline, run["pipeline_id"]
        )
        try:
            created = await asyncio.to_thread(
                self._run_monitor.create_continuation,
                run_id,
                rerun=rerun,
                workspace_acceptance=acceptance,
                dag_snapshot_id=snapshot["id"] if snapshot is not None else None,
                entry_plan_record=(
                    derived.to_record()
                    if derived is not None
                    and (derived.has_assumed_nodes or caller_plan is not None)
                    else None
                ),
            )
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        outcome = created["outcome"]
        if outcome == "created":
            asyncio.create_task(
                self._runner.run(
                    run["pipeline_id"],
                    run_id=created["continuation"],
                    binding_profile=created["binding_profile"],
                    **_run_level_control_kwargs(source),
                )
            )
            frame = self._continue_ok_frame(
                run_id, created["continuation"], plan, differences, plan_unavailable, settings
            )
            self._add_entry_plan_fields(frame, derived)
            await _send(ws, frame)
        elif outcome == CONCURRENCY_KEY_HELD_CODE:
            await _send(
                ws,
                _concurrency_key_held_frame(created["concurrency_key"], created["holding_run_id"]),
            )
        elif outcome == "concurrency_cap_reached":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "concurrency_cap_reached",
                    "message": "Continuation dropped: concurrency cap reached with drop policy",
                },
            )
        else:
            await self._send_continue_chain_answer(ws, run_id, created, record, rerun)

    async def _handle_runs_fix(self, ws: ServerConnection, msg: dict) -> None:
        """Hand a `failed` run to the `artalized/run-fix-helper` pipeline (REQ-PLATFORM-083).

        Answers `runs.fix_ok` with the helper run's id. Refusals, each starting no run:
        `invalid_status`, `node_not_failed`, `node_required` (listing the failed nodes),
        `helper_not_offered` (the run is itself a helper run), `helper_unavailable` and
        `upgrade_in_progress`.
        """
        run_id = msg.get("run_id")
        project_id = msg.get("project_id")
        node_id = msg.get("node_id")
        for field, value in (("run_id", run_id), ("project_id", project_id)):
            if not value:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": "missing_field",
                        "message": f"Missing required field: {field}",
                        "field": field,
                    },
                )
                return
        if node_id is not None and (not isinstance(node_id, str) or not node_id):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_input",
                    "field": "node_id",
                    "message": "node_id must be a non-empty string",
                },
            )
            return
        helper = self._run_fix_helper
        try:
            plan = await asyncio.to_thread(helper.prepare, project_id, run_id, node_id)
            helper_run_id = await helper.launch(plan)
        except RunFixRefusal as refusal:
            await _send(ws, refusal.to_frame())
            return
        except UpgradeInProgressError as refusal:
            await _send_upgrade_refusal(ws, refusal)
            return
        await _send(
            ws,
            {
                "type": "runs.fix_ok",
                "run_id": run_id,
                "node_id": plan.node_id,
                "helper_run_id": helper_run_id,
            },
        )

    async def _runs_continue_chain_refusal(self, run_id: str) -> dict | None:
        """Return the chain outcome that stops or answers a request, `None` when it may proceed."""
        state = await asyncio.to_thread(self._run_monitor.continuation_state, run_id)
        return None if state["outcome"] == "continuable" else state

    async def _send_continue_chain_answer(
        self, ws: ServerConnection, run_id: str, state: dict, record: Any, rerun: list[str]
    ) -> None:
        """Answer a request the run's chain decides: the live continuation or a refusal."""
        outcome = state["outcome"]
        if outcome == "live":
            source = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
            plan, unavailable = await asyncio.to_thread(
                compute_reuse_plan,
                self._run_monitor.db_path,
                record.workspace_path,
                record.pipeline_config,
                source,
                rerun,
            )
            settings = await self._compare_continue_settings(record, source)
            frame = self._continue_ok_frame(
                run_id, state["continuation"], plan, [], unavailable, settings
            )
            frame["reused_existing"] = True
            await _send(ws, frame)
        elif outcome == "superseded":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "superseded",
                    "message": (
                        f"Run {run_id!r} was continued and that attempt ended; the latest run of "
                        f"the chain is {state['latest_run_id']!r}"
                    ),
                    "run_id": run_id,
                    "latest_run_id": state["latest_run_id"],
                },
            )
        elif outcome == "deep_audit_run":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "deep_audit_run",
                    "message": (
                        f"Run {run_id!r} is the auditor run of deep audit "
                        f"{state['deep_audit_id']!r}, which closed with it; plan a new one with "
                        "`artalized deep-audit plan`"
                    ),
                    "run_id": run_id,
                    "deep_audit_id": state["deep_audit_id"],
                },
            )
        elif outcome == "audit_patch_run":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "audit_patch_run",
                    "message": (
                        f"Run {run_id!r} is a paid run of audit-patch plan {state['plan_id']!r}, "
                        "which no longer reads its results; plan the finding again with "
                        "`artalized audit-patch plan`"
                    ),
                    "run_id": run_id,
                    "plan_id": state["plan_id"],
                },
            )
        elif outcome == "not_found":
            await _send(
                ws,
                {"type": "error", "code": "not_found", "message": f"Run not found: {run_id!r}"},
            )
        else:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_status",
                    "message": (
                        f"Run status is {state['status']!r}, not 'failed', 'cancelled' or 'incomplete'"
                    ),
                    "run_id": run_id,
                    "status": state["status"],
                },
            )

    @staticmethod
    def _add_entry_plan_fields(frame: dict, derived: Any) -> None:
        """Add the entry plan and the probe's result to an answer when the probe was consulted."""
        frame.update(entry_plan_answer_fields(derived))

    @staticmethod
    def _continue_ok_frame(
        source_run_id: str,
        continuation_run_id: str | None,
        plan: list[dict],
        differences: list[dict],
        plan_unavailable: str | None,
        settings: tuple[list[dict], str | None],
        *,
        dry_run: bool = False,
    ) -> dict:
        """Build the answer; *settings* is what `compare_settings` returned."""
        setting_differences, settings_not_compared = settings
        frame = {
            "type": "runs.continue_ok",
            "source_run_id": source_run_id,
            "continuation_run_id": continuation_run_id,
            "plan": plan,
            "workspace_differences": differences,
            "dry_run": dry_run,
            "reused_existing": False,
        }
        if plan_unavailable is not None:
            frame["plan_unavailable"] = plan_unavailable
        if setting_differences:
            frame["setting_differences"] = setting_differences
        if settings_not_compared is not None:
            frame["settings_not_compared"] = settings_not_compared
        return frame

    async def _compare_continue_settings(
        self, record: Any, source: dict
    ) -> tuple[list[dict], str | None]:
        """Return what `compare_settings` finds for a continuation of *source*, off the event loop."""
        return await asyncio.to_thread(
            compare_settings,
            self._run_monitor.db_path,
            record.workspace_path,
            record.pipeline_config,
            source,
        )

    async def _answered_held_worktree(
        self, ws: ServerConnection, run_id: str, source: dict, record: Any, rerun: list[str]
    ) -> bool:
        """Answer a request whose worktree is held; `False` when it is free and the request may proceed.

        The holder can be the live continuation a concurrent request started, which is the answer then.
        """
        held = await self._continue_worktree_holder(source, record)
        if held is None:
            return False
        live = await self._runs_continue_chain_refusal(run_id)
        if live is not None and live["outcome"] == "live":
            await self._send_continue_chain_answer(ws, run_id, live, record, rerun)
        else:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "worktree_locked",
                    "message": f"worktree {held['worktree_path']} is held by run {held['run_id']}",
                    "worktree_path": held["worktree_path"],
                    "holding_run_id": held["run_id"],
                },
            )
        return True

    async def _continue_worktree_holder(self, source: dict, record: Any) -> dict | None:
        """Return the active lock on the source run's execution worktree, or `None` when free."""
        if await asyncio.to_thread(self._run_monitor.concurrency_key_of, source["id"]) is not None:
            return None
        context = InvocationContext.from_json(source.get("invocation_context"))
        takes_lock = await asyncio.to_thread(
            pipeline_takes_worktree_lock, record.workspace_path, record.pipeline_config
        )
        return await self._worktree_held_by_other_run(lock_key_for(context) if takes_lock else None)

    async def _close_open_hitl_turns_for_run(
        self, run_id: str, *, node_run_ids: set[str] | None = None
    ) -> None:
        """Resolve open HITL turns for a run and notify subscribers.

        Mirrors the resolve path in ``_handle_hitl_respond_accept``: each open
        item is marked RESOLVED, its node run is transitioned out of the
        ``hitl_needed`` wait into ``cancelled``, and a ``node_run_state_changed``
        push is emitted to run subscribers so a CLI/UI blocking on the stream
        observes the closed node.

        With ``node_run_ids`` omitted (the ``runs.cancel`` caller), every open
        item for the run is closed. ``runs.resume``'s restart-respawn path
        (REQ-SERVER-037 task-03) passes the specific set of node runs it is
        resetting, so it closes only those turns and leaves any other open
        HITL item on the run (there should be none once every non-terminal
        node is reset, but the filter keeps this helper's contract exact
        either way) alone.
        """
        open_items = await asyncio.to_thread(self._store.list_open_hitl_items_for_run, run_id)
        if node_run_ids is not None:
            open_items = [item for item in open_items if item.node_run_id in node_run_ids]
        subscribers = self._run_subs.get(run_id, set())
        for item in open_items:
            item.status = HitLStatus.RESOLVED
            item.updated_at = utcnow()
            await asyncio.to_thread(self._store.save_hitl_item, item)

            node_run_id = item.node_run_id
            if not node_run_id:
                continue
            await asyncio.to_thread(
                self._run_monitor.update_node_run_status, node_run_id, "cancelled"
            )
            if not subscribers:
                continue
            node_id = await asyncio.to_thread(
                self._run_monitor.get_node_id_for_node_run, node_run_id
            )
            short_id = await asyncio.to_thread(
                self._run_monitor.get_short_id_for_node_run, node_run_id
            )
            name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
            # The boundary tag every `node_run_state_changed` frame carries
            # (AC-010, bug-016) — a cancelled HITL node may live inside a
            # subpipeline, and an untagged frame reads as parent-scoped.
            variable_scope = await asyncio.to_thread(
                self._run_monitor.get_variable_scope_for_node_run, node_run_id
            )
            resolved_node_id = node_id or node_run_id
            resolved_short_id = short_id or resolved_node_id
            await self._push_to_subscribers(
                subscribers,
                {
                    "type": "node_run_state_changed",
                    "run_id": run_id,
                    "node_run_id": node_run_id,
                    "node_id": resolved_node_id,
                    "short_id": resolved_short_id,
                    "node_name": _display_node_name(
                        name_map, resolved_short_id, variable_scope, run_id
                    ),
                    "status": "cancelled",
                    "variable_scope": variable_scope,
                },
            )

    # ------------------------------------------------------------------
    # REQ-PIPELINE-073: debug-mode pause/restart of an in-flight node
    # ------------------------------------------------------------------

    # This record shape's own version (independent of the platform release
    # version and of PUBLIC_API_VERSION), so a future change to what a
    # `paused_nodes` row carries is self-describing to a reader that saved
    # an older shape across an engine/server upgrade (AC-005).
    _PAUSE_STATE_SCHEMA_VERSION = 1

    # Node config fields that determine the node's position in the DAG
    # (REQ-PIPELINE-073 AC-003). This pipeline DSL has no literal
    # `next:`/`branches:` field -- edges are inferred entirely from a node's
    # own `input:` (and, for merge nodes, `converge:`) referencing its
    # upstream, never declared on the upstream node itself -- so these are
    # the fields that actually determine structure here; see the spec
    # amendment for the mapping from the requirement's generic wording.
    # `id` is included defensively even though it is never a key *within* a
    # node's own YAML mapping (it is the dict key in `pipeline.nodes`, so a
    # patch can never actually smuggle it through the merge below) -- an
    # explicit rejection is a clearer error than a silently-ignored field.
    _STRUCTURAL_NODE_CONFIG_FIELDS = frozenset({"id", "type", "input", "converge"})

    async def _push_node_run_state_changed(
        self, run_id: str, node_run_id: str, status: str
    ) -> None:
        """Push a `node_run_state_changed` frame to a run's subscribers.

        Mirrors the inline push block in `_handle_hitl_respond_accept` /
        `_close_open_hitl_turns_for_run`: resolves the node's display
        identity and boundary tag fresh (this emitter never lists the run's
        rows) and pushes only when subscribers exist.
        """
        subscribers = self._run_subs.get(run_id, set())
        if not subscribers:
            return
        node_id = await asyncio.to_thread(self._run_monitor.get_node_id_for_node_run, node_run_id)
        short_id = await asyncio.to_thread(self._run_monitor.get_short_id_for_node_run, node_run_id)
        name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
        variable_scope = await asyncio.to_thread(
            self._run_monitor.get_variable_scope_for_node_run, node_run_id
        )
        resolved_node_id = node_id or node_run_id
        resolved_short_id = short_id or resolved_node_id
        await self._push_to_subscribers(
            subscribers,
            {
                "type": "node_run_state_changed",
                "run_id": run_id,
                "node_run_id": node_run_id,
                "node_id": resolved_node_id,
                "short_id": resolved_short_id,
                "node_name": _display_node_name(
                    name_map, resolved_short_id, variable_scope, run_id
                ),
                "status": status,
                "variable_scope": variable_scope,
            },
        )

    async def _resolve_live_node_config_for_pipeline(
        self, pipeline_id: str | None, node_storage_key: str
    ) -> dict | None:
        """Re-read one node's own mapping from the pipeline's current YAML.

        This is the authoritative "config" a pause-state record captures --
        not the lossy, UI-oriented DAG-snapshot projection `runs.dag` serves
        (which strips a node down to id/type/name/resource/interactive for
        display). Returns `None` when the pipeline record, the YAML file, or
        the node's own entry cannot be resolved (a pipeline deleted or
        re-registered between the run starting and the pause request, or a
        node YAML that has since been edited to remove the node).
        """
        if pipeline_id is None:
            return None
        try:
            record = await asyncio.to_thread(self._registry.get, pipeline_id)
        except PipelineNotFoundError:
            return None
        try:
            yaml_path = await _resolve_within_workspace(
                Path(record.workspace_path), record.pipeline_config
            )
        except _PathOutsideWorkspaceError:
            return None
        try:
            content = await asyncio.to_thread(yaml_path.read_text, encoding="utf-8")
        except OSError:
            return None
        try:
            raw = yaml.safe_load(content)
        except yaml.YAMLError:
            return None
        nodes_map = ((raw or {}).get("pipeline") or {}).get("nodes")
        if not isinstance(nodes_map, dict):
            return None
        node_config = nodes_map.get(node_storage_key)
        return node_config if isinstance(node_config, dict) else None

    async def _signal_node_process_group(self, pid: int, sig: int) -> bool:
        """Signal a node subprocess's process GROUP with *sig*.

        REQ-PIPELINE-073 / REQ-SERVER-037: the recorded pid is the sandbox
        (`bwrap`) root under enforcement, and a signal delivered to a lone
        pid does not propagate to the children it manages, so the whole
        process tree is only reliably reached through its group. Returns
        `False` when the process has already exited (`ProcessLookupError`)
        or cannot be signalled (`PermissionError`); the caller decides what
        that means for its own state.
        """
        try:
            pgid = await asyncio.to_thread(os.getpgid, pid)
            await asyncio.to_thread(os.killpg, pgid, sig)
        except (ProcessLookupError, PermissionError):
            return False
        return True

    async def _suspend_hitl_reply_target(self, run_id: str, node_run_id: str) -> bool:
        """SIGSTOP a HITL reply's target node run if the enclosing run is paused.

        REQ-SERVER-037 AC-004: an open `hitl_needed` turn stays answerable
        while its run is paused, but once the reply is accepted the node
        must not resume progress until `runs.resume` sends SIGCONT. Called
        by `_handle_hitl_respond_accept` / `_handle_hitl_review_decide`
        AFTER the reply is persisted but BEFORE the node run's status
        transition, so an accepted reply is never rejected — only the
        node's own progress is deferred. Returns `True` when the node was
        suspended (the caller should write `paused` instead of `running`),
        or `False` when the run is not paused, the node run row is missing,
        it has no live pid (a pid-less agent_router/merge node has nothing to
        freeze), or the signal delivery itself failed (an unexpectedly dead
        process, left for the caller's normal `running` transition rather
        than surfaced as an error here, since the reply itself already
        succeeded).
        """
        run_state = await asyncio.to_thread(self._run_monitor.get_run_state, run_id)
        if run_state is None or run_state["status"] != "paused":
            return False
        node_run = await asyncio.to_thread(self._run_monitor.get_node_run, node_run_id)
        if node_run is None:
            return False
        pid = node_run["pid"]
        if pid is None:
            return False
        return await self._signal_node_process_group(pid, signal.SIGSTOP)

    async def _move_node_run(self, node_run_id: str, from_status: str, to_status: str) -> bool:
        return await asyncio.to_thread(
            self._run_monitor.move_node_run_status, node_run_id, from_status, to_status
        )

    async def _suspend_running_node_run(self, node_run: dict) -> bool:
        """SIGSTOP a `running` node run's process group and mark it `paused`.

        Shared by `runs.pause` (REQ-SERVER-037) with the debug-mode
        suspension `debug.pause_node` builds on (REQ-PIPELINE-073), via
        `_signal_node_process_group`. Skips (returns `False`) a pid-less node
        run -- agent_router/merge nodes execute in-process and finish on their own,
        with no subprocess to freeze. Does NOT create a `paused_nodes` row:
        that table stays the node-level debug record, and its absence is how
        `runs.resume` tells a run-paused node apart from a debug-paused one.
        """
        pid = node_run["pid"]
        if pid is None:
            return False
        if not await self._signal_node_process_group(pid, signal.SIGSTOP):
            return False
        if not await self._move_node_run(node_run["id"], "running", "paused"):
            # The step ended, or asked a question, before it was stopped.
            await self._signal_node_process_group(pid, signal.SIGCONT)
            return False
        await self._push_node_run_state_changed(node_run["run_id"], node_run["id"], "paused")
        return True

    async def _handle_debug_pause_node(self, ws: ServerConnection, msg: dict) -> None:
        """Suspend a running node's subprocess and persist its pause state.

        REQ-PIPELINE-073 AC-001/AC-006. Targets a node in `running` status
        only: a node already in `hitl_needed` (REQ-PIPELINE-027) is a
        distinct lifecycle state and is rejected with a structured error
        rather than double-paused. The subprocess is signalled via its
        process *group* (`os.killpg`), not the bare pid, mirroring
        `_terminate_process_group` in the engine's `sandbox.py`: under
        sandbox enforcement the recorded pid is the `bwrap` root, and
        SIGSTOP delivered to a lone pid does not propagate to the children it
        manages, so only the group signal reliably freezes the whole tree.
        """
        node_run_id = msg.get("node_run_id")
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return

        node_run = await asyncio.to_thread(self._run_monitor.get_node_run, node_run_id)
        if node_run is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Node run not found: {node_run_id!r}",
                },
            )
            return

        status = node_run["status"]
        if status == "hitl_needed":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "hitl_needed_conflict",
                    "message": (
                        "Node run is paused awaiting human input (REQ-PIPELINE-027); "
                        "pause_node targets a running node and cannot double-pause it"
                    ),
                    "node_run_id": node_run_id,
                },
            )
            return
        if status != "running":
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_status",
                    "message": f"Node run status is {status!r}, not 'running'",
                    "node_run_id": node_run_id,
                    "status": status,
                },
            )
            return

        pid = node_run["pid"]
        if pid is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "pid_unavailable",
                    "message": (
                        "No subprocess pid recorded for this node run -- it may not "
                        "have spawned a real OS process yet, or is a node type that "
                        "never does (e.g. agent_router/merge)"
                    ),
                    "node_run_id": node_run_id,
                },
            )
            return

        if not await self._signal_node_process_group(pid, signal.SIGSTOP):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "process_not_found",
                    "message": f"No live process for recorded pid {pid}",
                    "node_run_id": node_run_id,
                },
            )
            return

        run_id = node_run["run_id"]
        node_id = node_run["node_id"]
        variable_scope = node_run["variable_scope"] or run_id
        inputs = await asyncio.to_thread(self._store.list_variables, run_id, variable_scope)
        outputs = {
            "output": node_run["output"],
            "output_detail": node_run["output_detail"],
        }
        config = await self._resolve_live_node_config_for_pipeline(
            await asyncio.to_thread(self._run_monitor.get_pipeline_id_for_node_run, node_run_id),
            node_id,
        )
        run_state = {
            "status": status,
            "start_timestamp": node_run["start_timestamp"],
            "pid": pid,
        }
        paused_at = utcnow()
        await asyncio.to_thread(
            self._run_monitor.create_paused_node_record,
            node_run_id=node_run_id,
            run_id=run_id,
            node_id=node_id,
            pid=pid,
            inputs=json.dumps(inputs),
            outputs=json.dumps(outputs),
            config=json.dumps(config or {}),
            run_state=json.dumps(run_state),
            schema_version=self._PAUSE_STATE_SCHEMA_VERSION,
            paused_at=paused_at,
        )
        if not await self._move_node_run(node_run_id, "running", "paused"):
            # The step ended, or asked a question, before it was stopped.
            await asyncio.to_thread(self._run_monitor.delete_paused_node_record, node_run_id)
            await self._signal_node_process_group(pid, signal.SIGCONT)
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_status",
                    "message": "Node run is no longer 'running'",
                    "node_run_id": node_run_id,
                },
            )
            return
        await self._push_node_run_state_changed(run_id, node_run_id, "paused")

        await _send(
            ws,
            {
                "type": "debug.pause_node_ok",
                "node_run_id": node_run_id,
                "run_id": run_id,
                "status": "paused",
                "paused_at": paused_at,
            },
        )

    async def _handle_debug_inspect_paused_node(self, ws: ServerConnection, msg: dict) -> None:
        """Return a paused node's captured inputs/outputs/config/run-state.

        REQ-PIPELINE-073 AC-002. Read-only; survives an engine restart
        because the record lives in SQLite, not the engine's own memory
        (AC-004) -- this handler reads the same row regardless of whether
        the engine process that paused the node is still running.
        """
        node_run_id = msg.get("node_run_id")
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return

        record = await asyncio.to_thread(self._run_monitor.get_paused_node_record, node_run_id)
        if record is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No paused-node record for node_run_id={node_run_id!r}",
                },
            )
            return

        await _send(
            ws,
            {
                "type": "debug.inspect_paused_node_ok",
                "node_run_id": node_run_id,
                "run_id": record["run_id"],
                "node_id": record["node_id"],
                "inputs": json.loads(record["inputs"]),
                "outputs": json.loads(record["outputs"]) if record["outputs"] else None,
                "config": json.loads(record["config"]),
                "run_state": json.loads(record["run_state"]),
                "schema_version": record["schema_version"],
                "paused_at": record["paused_at"],
            },
        )

    async def _handle_debug_patch_and_resume(self, ws: ServerConnection, msg: dict) -> None:
        """Validate and apply a config-only patch, then resume the node.

        REQ-PIPELINE-073 AC-003. Rejects a patch touching any structural
        field (`_STRUCTURAL_NODE_CONFIG_FIELDS`) with a validation error --
        keeping DAG-structure changes supervised-and-proposal-only per
        REQ-PLATFORM-030 regardless of caller intent. The already-suspended
        OS process group is resumed via SIGCONT with its original
        invocation: SIGSTOP/SIGCONT (this requirement's own recorded default
        suspend mechanism) has no facility to inject new argv/env into an
        already-forked process, so the patched config takes effect as the
        node's current config (observed by `inspect_paused_node`, applied to
        any subsequent re-execution) rather than by live-rewriting the
        running process -- see the spec Amendments section.
        """
        node_run_id = msg.get("node_run_id")
        patch = msg.get("config_patch")
        if not node_run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: node_run_id",
                    "field": "node_run_id",
                },
            )
            return
        if not isinstance(patch, dict):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing or invalid required field: config_patch (must be an object)",
                    "field": "config_patch",
                },
            )
            return

        record = await asyncio.to_thread(self._run_monitor.get_paused_node_record, node_run_id)
        if record is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"No paused-node record for node_run_id={node_run_id!r}",
                },
            )
            return

        structural_keys = sorted(self._STRUCTURAL_NODE_CONFIG_FIELDS & patch.keys())
        if structural_keys:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "structural_change_rejected",
                    "message": (
                        "config_patch may only change config fields; it must not "
                        f"alter structural/edge-determining field(s): {structural_keys}"
                    ),
                    "node_run_id": node_run_id,
                    "fields": structural_keys,
                },
            )
            return

        current_config = json.loads(record["config"])
        merged_config = {**current_config, **patch}

        pid = record["pid"]
        # Before the process continues, as in `_handle_runs_resume`.
        is_moved = await self._move_node_run(node_run_id, "paused", "running")
        if not await self._signal_node_process_group(pid, signal.SIGCONT):
            if is_moved:
                await self._move_node_run(node_run_id, "running", "paused")
            # The process died while paused (e.g. externally killed). Leave
            # the paused record and `paused` status untouched so the
            # operator can still inspect or cancel the run -- resume did not
            # actually happen, so nothing here should look like it did.
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "process_not_found",
                    "message": f"No live process for recorded pid {pid}",
                    "node_run_id": node_run_id,
                },
            )
            return

        await asyncio.to_thread(
            self._run_monitor.update_paused_node_config,
            node_run_id,
            json.dumps(merged_config),
        )
        await asyncio.to_thread(self._run_monitor.delete_paused_node_record, node_run_id)
        run_id = record["run_id"]
        await self._push_node_run_state_changed(run_id, node_run_id, "running")

        await _send(
            ws,
            {
                "type": "debug.patch_and_resume_ok",
                "node_run_id": node_run_id,
                "run_id": run_id,
                "status": "running",
                "config": merged_config,
            },
        )

    async def _handle_pipeline_read(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        if not workspace or not pipeline_config:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required fields: workspace, pipeline_config",
                },
            )
            return
        try:
            yaml_path = await _resolve_within_workspace(Path(workspace), pipeline_config)
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("pipeline_config"))
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve pipeline file: {exc}",
                },
            )
            return
        # Containment is checked against the workspace first, which is what keeps
        # a traversal out. Only once the address is known to be inside the
        # workspace does the platform layer answer for it: a first-party pack's
        # pipeline is never installed, so reading it any other way fails on a
        # file the editor is expected to open (REQ-PLATFORM-031).
        if not await asyncio.to_thread(yaml_path.is_file):
            resolved = await asyncio.to_thread(
                resolve_pack_address, Path(workspace), pipeline_config
            )
            if resolved is not None:
                yaml_path = resolved
        try:
            content = await asyncio.to_thread(yaml_path.read_text, encoding="utf-8")
        except FileNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Pipeline file not found: {pipeline_config}",
                },
            )
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to read pipeline file: {exc}",
                },
            )
            return
        # The client cannot itself tell a first-party pack address from an
        # authored/fetched one -- only the server, which already makes this
        # exact call on write (`pack_is_first_party` above), knows. Stating
        # it on the read reply lets the editor open read-only up front
        # instead of discovering the restriction only after a failed save.
        read_only = False
        read_only_reason: str | None = None
        pack_split = split_pack_address(pipeline_config)
        if pack_split is not None:
            pack_name, _relative = pack_split
            if is_first_party_pack(pack_name):
                read_only = True
                read_only_reason = _first_party_pack_refusal_message(pipeline_config, pack_name)
        # bug-011: the stub run below is a Python interpreter cold start plus
        # a full stub execution of the pipeline, which routinely exceeds the
        # editor client's 10s read timeout on every single open -- even
        # though the read itself (a file read plus, at worst, a pack
        # resolution) is near-instant. Reply with the content immediately so
        # the read never waits on it, and deliver the stub-run warning as an
        # asynchronous follow-up the editor renders when (if) it arrives.
        read_reply = {
            "type": "pipeline.read_ok",
            "workspace": workspace,
            "pipeline_config": pipeline_config,
            "yaml": content,
            "read_only": read_only,
        }
        if read_only_reason is not None:
            read_reply["read_only_reason"] = read_only_reason
        # The editor cannot read pack or extended node files itself, so the
        # server resolves each prefab instance's type for display. Only prefab
        # nodes that resolved appear; the key is absent when there are none.
        prefab_types = await asyncio.to_thread(prefab_types_for, content, Path(workspace))
        if prefab_types:
            read_reply["prefab_types"] = prefab_types
        # REQ-UI-119: which nodes the project's overlay on disk now changes, with the base
        # and effective values. Read-only display data; absent when the pipeline has no
        # overlay (or the engine would refuse it, which the review findings report).
        node_overlays = await asyncio.to_thread(editor_node_overlays, Path(workspace), yaml_path)
        if node_overlays:
            read_reply["node_overlays"] = node_overlays
        await _send(ws, read_reply)
        recipients = self._signed_in_people([ws])
        asyncio.create_task(
            self._send_stub_run_warning(recipients, workspace, pipeline_config, yaml_path)
        )

    async def _send_stub_run_warning(
        self,
        recipients: dict[ServerConnection, str],
        workspace: str,
        pipeline_config: str,
        yaml_path: Path,
    ) -> None:
        """Background half of `pipeline.read`: computes and delivers the
        stub-run warning after the read reply has already gone out (bug-011).

        REQ-PIPELINE-071 AC-011/AC-012: opening a pipeline runs a stubbed
        run implicitly. Read-only -- no artifact reconcile here, and never a
        reason to refuse the open (AC-010): a failure to even stub-run (e.g.
        the file is not yet a valid pipeline) surfaces no warning at all
        rather than blocking, exactly like a genuinely clean run. Silently
        drops the follow-up if the connection has since closed -- the editor
        may have navigated away before the stub run finished -- or if the
        person who opened the pipeline is no longer signed in on it.
        """
        stub_run_warning = await asyncio.to_thread(
            _stub_run_warning_text, Path(workspace), yaml_path
        )
        if stub_run_warning is None:
            return
        await self._send_to_recipients(
            recipients,
            {
                "type": "pipeline.stub_run_warning",
                "workspace": workspace,
                "pipeline_config": pipeline_config,
                "stub_run_warning": stub_run_warning,
            },
        )

    async def _register_written_pipeline_if_new(
        self,
        ws: ServerConnection,
        workspace: str,
        pipeline_config: str,
        pack_split: tuple[str, tuple[str, ...]] | None,
        yaml_path: Path,
    ) -> tuple[str | None, str | None]:
        """Auto-register a plain workspace pipeline file `pipeline.write` just wrote.

        bug-006: `pipeline.write` used to touch only registry records that
        already named `pipeline_config` (to drop the cached inputs schema and
        refresh the DAG snapshot); a config with no record yet -- e.g. a file
        the editor's "copy into workspace" action just created -- stayed
        invisible to `list_pipelines` until a server restart re-scanned the
        workspace. This registers it through the same gate and helpers
        `_handle_register` uses, so it appears without a restart.

        Returns `(pipeline_id, registration_error)`. `pipeline_id` is set
        whenever a live record -- pre-existing or freshly created -- names
        this config; `registration_error` is set only when registration was
        attempted and failed.
        """
        if pack_split is not None:
            # Pack addresses are owned by install-packs reconciliation
            # (`_reconcile_pack_pipelines`) and must never be registered here.
            return None, None
        for record in self._registry.list_by_workspace(workspace):
            if record.pipeline_config == pipeline_config:
                return record.id, None
        registrant = self._resolve_registrant(ws)
        if not registrant.is_permitted:
            # The write already succeeded and is already on disk; it simply
            # is not registered. `pipeline.write` has its own permission gate,
            # so this is silent -- never `_send_registration_denied`.
            return None, None
        try:
            inputs_schema = await self._scan_for_registration(yaml_path, require_readable=True)
        except PipelineValidationError as exc:
            return None, str(exc)
        record = await asyncio.to_thread(
            self._registry.register,
            workspace,
            pipeline_config,
            registrant_subject=registrant.subject,
            registrant_email=registrant.email,
            registrant_via_localhost=registrant.via_localhost,
        )
        await self._finalize_registration(record, yaml_path, inputs_schema)
        # Deliberately no `auto_start_if_declared` and no schedule
        # registration here: a save/copy must never launch a run or arm a
        # schedule as a side effect, unlike an explicit `register_pipeline`.
        return record.id, None

    async def _send_skill_error(
        self, ws: ServerConnection, verb: str, msg: dict, code: str, message: str, **extra
    ) -> None:
        await _send(
            ws,
            {
                "type": f"{verb}_error",
                "workspace": msg.get("workspace"),
                "skill_ref": msg.get("skill_ref"),
                "code": code,
                "message": message,
                **extra,
            },
        )

    async def _bind_skill_contract(self, msg: dict, contract: str) -> _BoundSkill | None:
        """Resolve the contract through the pipeline named by ``pipeline_id``, if any.

        ``None`` when the message carries no pipeline context: the bare
        reference then resolves exactly as before. With context, an unknown
        pipeline is ``not_found`` naming it, and the optional ``binding_profile``
        overrides the pipeline's declared one.
        """
        pipeline_id = msg.get("pipeline_id")
        if pipeline_id is None:
            return None
        binding_profile = msg.get("binding_profile")
        if not isinstance(pipeline_id, str) or not pipeline_id.strip():
            raise _SkillRefusal("invalid_reference", "pipeline_id must be a non-empty string")
        if binding_profile is not None and (
            not isinstance(binding_profile, str) or not binding_profile.strip()
        ):
            raise _SkillRefusal("invalid_reference", "binding_profile must be a non-empty string")
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            raise _SkillRefusal(
                "not_found",
                f"Skill not found for contract '{contract}': unknown pipeline '{pipeline_id}'",
            ) from None
        if not _skill_path_segments_are_safe(contract):
            raise _SkillRefusal("invalid_reference", f"Skill reference '{contract}' is malformed")
        workspace_root = Path(record.workspace_path)
        return await asyncio.to_thread(
            _bound_skill_reference,
            workspace_root,
            pipeline_yaml_path(workspace_root, record.pipeline_config),
            contract,
            binding_profile.strip() if isinstance(binding_profile, str) else None,
        )

    async def _bind_node_run_contract(
        self, workspace: str, contract: str, run_id: str, node_run_id: str
    ) -> _BoundSkill:
        """Resolve the contract through the pipeline the named node run belongs to.

        The pipeline is worked out from what the run recorded: its DAG snapshot and the node
        run's scope. The profile is the run's recorded one, else the pipeline's declared one,
        else ``default``. A node run that is not a node run of *run_id*, or whose run's
        workspace is not *workspace*, is ``not_found`` naming the ids.
        """
        unknown = _SkillRefusal(
            "not_found",
            f"Skill not found for contract '{contract}': node run '{node_run_id}' of run "
            f"'{run_id}' is unknown in workspace '{workspace}'",
        )
        if not _skill_path_segments_are_safe(contract):
            raise _SkillRefusal("invalid_reference", f"Skill reference '{contract}' is malformed")
        context = await asyncio.to_thread(
            self._run_monitor.get_node_run_pipeline_context, run_id, node_run_id
        )
        if context is None:
            raise unknown
        try:
            record = self._registry.get(context.pipeline_id)
        except PipelineNotFoundError:
            raise unknown from None
        if record.workspace_path.rstrip("/") != workspace.rstrip("/"):
            raise unknown
        return await asyncio.to_thread(
            _bound_node_run_skill, record, context, contract, node_run_id
        )

    @asynccontextmanager
    async def _skill_binding(self, msg: dict, contract: str):
        """Bind *contract* for a skill verb and hold the request's pack scope while it resolves.

        Yields the :class:`_BoundSkill` (``None`` for a request naming no pipeline or node
        run). A request naming a node run enters the generated-pack keys its run recorded
        around the whole resolution, so a generated pack resolves to the key directory the
        run used and never to a newer generation.
        """
        node_run = _requested_node_run(msg)
        if node_run is None:
            yield await self._bind_skill_contract(msg, contract)
            return
        run_id, node_run_id = node_run
        keys = await asyncio.to_thread(self._run_monitor.generated_pack_keys_for_run, run_id)
        try:
            with recorded_generated_pack_scope(keys):
                yield await self._bind_node_run_contract(
                    msg["workspace"], contract, run_id, node_run_id
                )
        except RECORDED_PACK_ERRORS as error:
            raise _SkillRefusal(
                "not_found",
                f"Skill not found for contract '{contract}' of node run '{node_run_id}': {error}",
            ) from None

    async def _handle_skill_read(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        skill_ref = msg.get("skill_ref")
        if not workspace or not skill_ref:
            await self._send_skill_error(
                ws,
                "skill.read",
                msg,
                "missing_fields",
                "Missing required fields: workspace, skill_ref",
            )
            return
        try:
            async with self._skill_binding(msg, skill_ref) as bound:
                skill = await _resolve_skill_file(Path(workspace), skill_ref, bound)
            content_bytes = await asyncio.to_thread(skill.path.read_bytes)
            content = content_bytes.decode("utf-8")
        except _SkillRefusal as refusal:
            await self._send_skill_error(ws, "skill.read", msg, refusal.code, refusal.message)
            return
        except (OSError, UnicodeDecodeError) as exc:
            await self._send_skill_error(
                ws, "skill.read", msg, "io_error", f"Failed to read skill: {exc}"
            )
            return
        reply = {
            "type": "skill.read_ok",
            "workspace": workspace,
            "skill_ref": skill_ref,
            "content": content,
            "content_hash": _skill_content_hash(content_bytes),
            "path": skill.display_path,
            "read_only": skill.read_only,
        }
        if skill.read_only_reason is not None:
            reply["read_only_reason"] = skill.read_only_reason
        await _send(ws, reply)

    async def _send_script_error(
        self, ws: ServerConnection, msg: dict, code: str, message: str
    ) -> None:
        await _send(
            ws,
            {
                "type": "script.read_error",
                "workspace": msg.get("workspace"),
                "script_ref": msg.get("script_ref"),
                "code": code,
                "message": message,
            },
        )

    async def _handle_script_read(self, ws: ServerConnection, msg: dict) -> None:
        """Read a script node's script, resolved exactly as the engine resolves it.

        Read-only by design: the verb has no write counterpart, because editing a script
        that runs in the sandbox is a separate trust question.
        """
        workspace = msg.get("workspace")
        script_ref = msg.get("script_ref")
        if not workspace or not isinstance(script_ref, str) or not script_ref:
            await self._send_script_error(
                ws, msg, "missing_fields", "Missing required fields: workspace, script_ref"
            )
            return
        try:
            script = await asyncio.to_thread(resolve_script_file, Path(workspace), script_ref)
            content_bytes = await asyncio.to_thread(script.path.read_bytes)
            content = content_bytes.decode("utf-8")
        except ScriptRefusal as refusal:
            await self._send_script_error(ws, msg, refusal.code, refusal.message)
            return
        except (OSError, UnicodeDecodeError) as exc:
            await self._send_script_error(ws, msg, "io_error", f"Failed to read script: {exc}")
            return
        await _send(
            ws,
            {
                "type": "script.read_ok",
                "workspace": workspace,
                "script_ref": script_ref,
                "content": content,
                "content_hash": _skill_content_hash(content_bytes),
                "path": script.display_path,
                "read_only": True,
                "pack": script.pack,
            },
        )

    async def _handle_skill_write(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        skill_ref = msg.get("skill_ref")
        content = msg.get("content")
        expected_hash = msg.get("expected_hash")
        if not workspace or not skill_ref or not isinstance(content, str):
            await self._send_skill_error(
                ws,
                "skill.write",
                msg,
                "missing_fields",
                "Missing required fields: workspace, skill_ref, content",
            )
            return
        bound = None
        try:
            async with self._skill_binding(msg, skill_ref) as bound:
                skill = await _resolve_skill_file(Path(workspace), skill_ref, bound)
            if skill.read_only:
                raise _SkillRefusal("read_only", skill.read_only_reason or "Skill is read-only")
            current_bytes = await asyncio.to_thread(skill.path.read_bytes)
            current_hash = _skill_content_hash(current_bytes)
            if expected_hash is not None and expected_hash != current_hash:
                await self._send_skill_error(
                    ws,
                    "skill.write",
                    msg,
                    "conflict",
                    "The skill changed on disk since it was read.",
                    current_hash=current_hash,
                )
                return
            new_bytes = content.encode("utf-8")
            await asyncio.to_thread(_atomic_write_bytes, skill.path, new_bytes)
        except _SkillRefusal as refusal:
            await self._send_skill_error(ws, "skill.write", msg, refusal.code, refusal.message)
            return
        except FileNotFoundError:
            message = f"Skill not found: {skill_ref}"
            if bound is not None and bound.from_node_run:
                message = _contract_not_found_message(
                    skill_ref, bound.profile, bound.pipeline_label, resolved_to=bound.reference
                )
            await self._send_skill_error(ws, "skill.write", msg, "not_found", message)
            return
        except OSError as exc:
            await self._send_skill_error(
                ws, "skill.write", msg, "io_error", f"Failed to write skill: {exc}"
            )
            return
        await _send(
            ws,
            {
                "type": "skill.write_ok",
                "workspace": workspace,
                "skill_ref": skill_ref,
                "content_hash": _skill_content_hash(new_bytes),
            },
        )

    async def _handle_pipeline_bindings_copy_targets(self, ws: ServerConnection, msg: dict) -> None:
        """Probe which workspace binding files a pack pipeline copy would write."""
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        if not workspace or not pipeline_config:
            await _send(
                ws,
                {"type": "error", "message": "Missing required fields: workspace, pipeline_config"},
            )
            return
        workspace_root = Path(workspace)
        plans = await asyncio.to_thread(_plan_pack_binding_copies, workspace_root, pipeline_config)
        targets = []
        try:
            for plan in plans:
                target = await _resolve_within_workspace(workspace_root, plan.relative_target)
                targets.append(
                    {
                        "profile": plan.profile,
                        "path": plan.relative_target,
                        "exists": await asyncio.to_thread(target.exists),
                    }
                )
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("pipeline_config"))
            return
        await _send(
            ws,
            {
                "type": "pipeline.bindings.copy_targets",
                "pipeline_config": pipeline_config,
                "targets": targets,
            },
        )

    async def _handle_pipeline_bindings_copy(self, ws: ServerConnection, msg: dict) -> None:
        """Copy a pack pipeline's shipped bindings byte-for-byte into the workspace."""
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        if not workspace or not pipeline_config:
            await _send(
                ws,
                {"type": "error", "message": "Missing required fields: workspace, pipeline_config"},
            )
            return
        workspace_root = Path(workspace)
        plans = await asyncio.to_thread(_plan_pack_binding_copies, workspace_root, pipeline_config)
        try:
            targets = [
                (plan, await _resolve_within_workspace(workspace_root, plan.relative_target))
                for plan in plans
            ]
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("pipeline_config"))
            return

        def write_all() -> list[str]:
            written = []
            for plan, target in targets:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(plan.source, target)
                written.append(plan.relative_target)
            return written

        try:
            written = await asyncio.to_thread(write_all)
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "pipeline.bindings.copy_error",
                    "message": f"Failed to copy bindings: {exc}",
                },
            )
            return
        await _send(
            ws,
            {
                "type": "pipeline.bindings.copy_ok",
                "pipeline_config": pipeline_config,
                "written": written,
            },
        )

    async def _handle_pipeline_validate(self, ws: ServerConnection, msg: dict) -> None:
        """`pipeline.validate`: `pipeline.write`'s checks, with no write."""
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        yaml_content = msg.get("yaml")
        if not workspace or not pipeline_config or yaml_content is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required fields: workspace, pipeline_config, yaml",
                },
            )
            return
        yaml_path, _pack_split, target_error = await self._resolve_pipeline_write_target(
            workspace, pipeline_config
        )
        if target_error is None:
            target_error = await self._pipeline_write_validation_error(
                workspace, yaml_path, yaml_content
            )
        if target_error is None:
            reply: dict = {
                "type": "pipeline.validate_ok",
                "workspace": workspace,
                "pipeline_config": pipeline_config,
            }
        elif target_error.get("type") == "pipeline.write_error":
            reply = {**target_error, "type": "pipeline.validate_error"}
        else:
            reply = target_error
        await _send(ws, reply)

    async def _resolve_pipeline_write_target(
        self, workspace: str, pipeline_config: str
    ) -> tuple[Path | None, tuple[str, list[str]] | None, dict | None]:
        """Resolve the file a `pipeline.write`/`pipeline.validate` addresses.

        Returns ``(yaml_path, pack_split, None)`` on success, or
        ``(None, None, error_payload)`` carrying the exact reply to send.
        """
        # Contained before anything is parsed or written, so a traversal never
        # reaches the filesystem at all. `pipeline_config` is either a pack
        # address (`<pack>:<relative>`) or a plain workspace-relative path; the
        # two are told apart the same way `resolve_pack_address` tells them
        # apart, because the write target for each is resolved differently.
        workspace_root_path = Path(workspace)
        try:
            await asyncio.to_thread(workspace_root_path.resolve)
        except OSError as exc:
            return (
                None,
                None,
                {
                    "type": "error",
                    "message": f"Failed to resolve pipeline file: {exc}",
                },
            )
        pack_split = split_pack_address(pipeline_config)
        if pack_split is None:
            try:
                yaml_path = await _resolve_within_workspace(workspace_root_path, pipeline_config)
            except _PathOutsideWorkspaceError:
                return None, None, _path_outside_workspace_error("pipeline_config")
            except OSError as exc:
                return (
                    None,
                    None,
                    {
                        "type": "error",
                        "message": f"Failed to resolve pipeline file: {exc}",
                    },
                )
        else:
            pack_name, relative = pack_split
            # The read path resolves a first-party pack's pipeline from the
            # platform layer, so the editor can open one. Writing it back is
            # refused rather than mirrored: a first-party pack is never
            # installed or authored into the workspace, so there is no
            # workspace-owned copy of the file for a write to land in.
            # Symmetric with the `pack_is_first_party` refusal `pack.remove`
            # gives.
            if is_first_party_pack(pack_name):
                return (
                    None,
                    None,
                    {
                        "type": "pipeline.write_error",
                        "code": "pack_is_first_party",
                        "message": _first_party_pack_refusal_message(pipeline_config, pack_name),
                        "field": "pipeline_config",
                    },
                )
            # An authored or fetched pack's file: resolved through the same
            # authored-then-fetched layering every pack address uses, and
            # required to already exist -- a pack pipeline is always written
            # by an install or authored by hand, never minted fresh by this
            # handler, so a pack address naming nothing on disk is a stale or
            # malformed request rather than a new file to create.
            resolved = await asyncio.to_thread(
                resolve_pack_file, workspace_root_path, pack_name, *relative
            )
            if resolved is None:
                return (
                    None,
                    None,
                    {
                        "type": "pipeline.write_error",
                        "message": f"Pipeline file not found: {pipeline_config}",
                    },
                )
            try:
                resolved_target = await asyncio.to_thread(resolved.resolve)
                await asyncio.to_thread(
                    _assert_within_workspace_or_config_root, resolved_target, workspace_root_path
                )
            except (OSError, _PathOutsideWorkspaceError):
                return None, None, _path_outside_workspace_error("pipeline_config")
            yaml_path = resolved
        return yaml_path, pack_split, None

    async def _pipeline_write_validation_error(
        self, workspace: str, yaml_path: Path, yaml_content: str
    ) -> dict | None:
        """Run every check `pipeline.write` applies before it writes.

        Returns the exact `pipeline.write_error` payload for the first failing
        check, or ``None`` when the content is acceptable. Writes nothing, so
        `pipeline.validate` shares it without a second code path.
        """
        try:
            parsed = yaml.safe_load(yaml_content)
        except yaml.YAMLError as exc:
            return {
                "type": "pipeline.write_error",
                "message": f"Invalid YAML syntax: {exc}",
            }
        schema_path = config_root(workspace) / "schemas" / "pipeline.schema.json"
        if schema_path.is_file():
            try:
                schema = json.loads(
                    await asyncio.to_thread(schema_path.read_text, encoding="utf-8")
                )
                await asyncio.to_thread(jsonschema.validate, parsed, schema)
            except jsonschema.ValidationError as exc:
                return {
                    "type": "pipeline.write_error",
                    "message": f"Schema validation failed: {exc.message}",
                }
            except (json.JSONDecodeError, OSError):
                pass  # Schema file unreadable — skip validation, write anyway

        new_nodes: dict = {}
        if isinstance(parsed, dict):
            pipeline_section = parsed.get("pipeline") or {}
            new_nodes = pipeline_section.get("nodes") or {}
        new_nodes = new_nodes if isinstance(new_nodes, dict) else {}

        # Reject duplicate uuid values within the pipeline.
        new_uuids = [
            v.get("uuid") for v in new_nodes.values() if isinstance(v, dict) and v.get("uuid")
        ]
        if len(new_uuids) != len(set(new_uuids)):
            return {
                "type": "pipeline.write_error",
                "message": "Duplicate uuid values within pipeline are not allowed",
            }

        # Reject duplicate name values within the pipeline.
        new_names = [
            v.get("name") for v in new_nodes.values() if isinstance(v, dict) and v.get("name")
        ]
        if len(new_names) != len(set(new_names)):
            return {
                "type": "pipeline.write_error",
                "message": "Duplicate name values within pipeline are not allowed",
            }

        # REQ-PIPELINE-078 AC-007: reject a base_session naming a nonexistent
        # node, a non-ancestor, a node type that records no session, or a
        # base_session shared by two concurrently-executable nodes -- the
        # same rule the engine refuses at startup (Task 02), enforced here
        # too so a non-editor client cannot store what the editor refuses.
        base_session_errors = await asyncio.to_thread(
            _base_session_write_errors, Path(workspace), yaml_content
        )
        if base_session_errors:
            return {
                "type": "pipeline.write_error",
                "message": "; ".join(base_session_errors),
            }

        # UUID mutation guard: the uuid field of an existing node may not change.
        if yaml_path.is_file():
            try:
                old_content = await asyncio.to_thread(yaml_path.read_text, encoding="utf-8")
                old_parsed = yaml.safe_load(old_content)
                if isinstance(old_parsed, dict):
                    old_pipeline = old_parsed.get("pipeline") or {}
                    old_nodes: dict = old_pipeline.get("nodes") or {}
                    old_nodes = old_nodes if isinstance(old_nodes, dict) else {}
                    # Identities the stored file already assigns. A node that
                    # carries no `uuid:` may be minted one (REQ-UI-077 AC-003),
                    # but never one of these: taking a uuid a sibling node
                    # currently holds is an identity transfer, not a migration,
                    # and every stored reference keyed on it — run history, DAG
                    # snapshots, the registry — would silently resolve to the
                    # wrong node.
                    stored_uuids = {
                        value.get("uuid")
                        for value in old_nodes.values()
                        if isinstance(value, dict) and value.get("uuid")
                    }
                    for node_key, node_data in new_nodes.items():
                        if node_key not in old_nodes:
                            continue  # newly added node — allowed
                        if not isinstance(node_data, dict) or not isinstance(
                            old_nodes[node_key], dict
                        ):
                            continue
                        old_uuid = old_nodes[node_key].get("uuid")
                        if old_uuid is None:
                            # REQ-UI-077 AC-003: a legacy node carries no
                            # `uuid:` at all, so the editor's REQ-UI-025
                            # migration mints one when the file is opened.
                            # That assignment IS the migration, not a mutation
                            # of an identity the author wrote — defaulting the
                            # missing value to the map key here rejected the
                            # very write REQ-UI-025 requires to be persisted,
                            # which only a real-path (non-stubbed) open ever
                            # observes. A node that DOES carry a uuid is still
                            # guarded below.
                            minted_uuid = node_data.get("uuid")
                            if minted_uuid in stored_uuids:
                                return {
                                    "type": "pipeline.write_error",
                                    "message": (
                                        f"UUID mutation rejected: node '{node_key}' "
                                        f"carries no stored uuid and cannot be "
                                        f"assigned '{minted_uuid}', which is already "
                                        f"held by another node in the pipeline"
                                    ),
                                }
                            continue
                        new_uuid = node_data.get("uuid", node_key)
                        if old_uuid != new_uuid:
                            return {
                                "type": "pipeline.write_error",
                                "message": (
                                    f"UUID mutation rejected: node '{node_key}' uuid "
                                    f"cannot change from '{old_uuid}' to '{new_uuid}'"
                                ),
                            }
            except (OSError, yaml.YAMLError):
                pass  # Cannot read persisted file — skip mutation guard
        return None

    async def _handle_pipeline_write(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        yaml_content = msg.get("yaml")
        if not workspace or not pipeline_config or yaml_content is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required fields: workspace, pipeline_config, yaml",
                },
            )
            return
        yaml_path, pack_split, target_error = await self._resolve_pipeline_write_target(
            workspace, pipeline_config
        )
        if target_error is not None:
            await _send(ws, target_error)
            return
        generated_refusal = await asyncio.to_thread(
            _generated_pipeline_write_refusal, Path(workspace), pipeline_config, yaml_path
        )
        if generated_refusal is not None:
            await _send(ws, generated_refusal)
            return
        validation_error = await self._pipeline_write_validation_error(
            workspace, yaml_path, yaml_content
        )
        if validation_error is not None:
            await _send(ws, validation_error)
            return
        try:
            yaml_path.parent.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(yaml_path.write_text, yaml_content, encoding="utf-8")
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to write pipeline file: {exc}",
                },
            )
            return
        # Drop the memoized inputs schema for every registration of the file
        # just rewritten. It is populated at registration from the on-disk
        # YAML, so an edit through this handler makes it stale:
        # `pipeline.scan_inputs` would keep answering the pre-edit inputs
        # schema until the pipeline was re-registered or the server restarted.
        # Dropping the entry suffices: the read path re-scans on a miss. The
        # scan walks a single pipeline's node map, so keying the invalidation
        # on the written file is correct here -- unlike the `interactive`
        # trait, whose derivation is transitive and is therefore not cached at
        # all (see __init__).
        for record in self._registry.list_by_workspace(workspace):
            if record.pipeline_config == pipeline_config:
                self._inputs_schema_cache.pop(record.id, None)
                self._inputs_schema_file_key.pop(record.id, None)
        # Refresh the persisted DAG snapshot so future runs see the latest
        # topology. Without this, snapshots captured at registration time
        # stay stale and the monitor renders the pre-edit DAG (missing
        # nodes added later via the editor). Best-effort: a parse failure
        # leaves the prior snapshot in place rather than overwriting it
        # with an empty one.
        written_record_ids: set[str] = set()
        for record in self._registry.list_by_workspace(workspace):
            if record.pipeline_config != pipeline_config:
                continue
            written_record_ids.add(record.id)
            try:
                nodes, edges = await asyncio.to_thread(
                    parse_pipeline_dag, yaml_path, workspace_root=Path(workspace)
                )
            except (FileNotFoundError, OSError, yaml.YAMLError):
                break
            if nodes:
                await self._save_dag_snapshot_with_sub_dags(record, nodes, edges)
            break
        # arch-001: parents embed this file's DAG as a callee, so they are stale too.
        await self._resnapshot_callers_of_written_pipeline(workspace, written_record_ids)
        # bug-006: a plain workspace-relative path with no live registration
        # (e.g. the editor's "copy into workspace" action) previously stayed
        # invisible to `list_pipelines` until a server restart re-scanned the
        # workspace -- only existing records were touched above. Register it
        # now, through the same gate and helpers `_handle_register` uses.
        pipeline_id, registration_error = await self._register_written_pipeline_if_new(
            ws, workspace, pipeline_config, pack_split, yaml_path
        )
        # bug-013: coverage generation plus a full stub run are two more
        # subprocess invocations (interpreter cold start each) on top of the
        # write already performed above -- on the measured pipeline this
        # dominates the save latency (~11.8s baseline). Mirror Task 11's
        # read-path fix: reply with `write_ok` immediately once the file is
        # safely on disk, and run coverage generation plus the stub-run
        # warning as an asynchronous follow-up on this same connection.
        write_ok: dict = {
            "type": "pipeline.write_ok",
            "workspace": workspace,
            "pipeline_config": pipeline_config,
            "pipeline_id": pipeline_id,
        }
        if registration_error is not None:
            write_ok["registration_error"] = registration_error
        await _send(ws, write_ok)
        recipients = self._signed_in_people([ws])
        asyncio.create_task(
            self._send_write_stub_run_warning(recipients, workspace, pipeline_config, yaml_path)
        )

    async def _send_write_stub_run_warning(
        self,
        recipients: dict[ServerConnection, str],
        workspace: str,
        pipeline_config: str,
        yaml_path: Path,
    ) -> None:
        """Background half of `pipeline.write`: generates the stub-coverage
        artifact and computes the stub-run warning after `write_ok` has
        already gone out (bug-013).

        REQ-PIPELINE-071 AC-011/AC-012: saving is a write trigger -- the
        coverage artifact is reconciled (generated fresh and written beside
        the pipeline) here, unlike the read-only open trigger. Both are
        best-effort: a stub-coverage/stub-run failure never fails the save
        that already succeeded (AC-010), and is never surfaced as an error
        since the write itself already succeeded. The follow-up is dropped
        in the same cases as that of `pipeline.read`.
        """
        await asyncio.to_thread(_invoke_stub_coverage_generate_cli, Path(workspace), yaml_path)
        await self._send_stub_run_warning(recipients, workspace, pipeline_config, yaml_path)

    # ------------------------------------------------------------------
    # REQ-PIPELINE-013 AC-003': on-demand pipeline tree review
    # ------------------------------------------------------------------

    async def _handle_review_pipeline(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        if not workspace or not pipeline_config:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required fields: workspace, pipeline_config",
                },
            )
            return
        try:
            yaml_path = await _resolve_within_workspace(Path(workspace), pipeline_config)
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("pipeline_config"))
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve pipeline file: {exc}",
                },
            )
            return
        # Same fallback as `_handle_pipeline_read`: a first-party pack's
        # pipeline is never materialized in the workspace, so reviewing it
        # any other way fails on a file the editor is expected to open
        # (REQ-BUG-004).
        if not await asyncio.to_thread(yaml_path.is_file):
            resolved = await asyncio.to_thread(
                resolve_pack_address, Path(workspace), pipeline_config
            )
            if resolved is not None:
                yaml_path = resolved
        report = await asyncio.to_thread(_invoke_review_cli, Path(workspace), yaml_path)
        if isinstance(report, _ReviewInvocationError):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": report.code,
                    "message": report.message,
                },
            )
            return
        await _send(
            ws,
            {
                "type": "review_pipeline",
                "workspace": workspace,
                "pipeline_config": pipeline_config,
                "report": report,
            },
        )

    # ------------------------------------------------------------------
    # REQ-PIPELINE-071: Stubbed-run path coverage, on demand
    # ------------------------------------------------------------------

    async def _handle_stub_run_pipeline(self, ws: ServerConnection, msg: dict) -> None:
        """On-demand stubbed run over the API -- the CLI's `stub-run` on the
        same terms (AC-007): same subprocess invocation pattern as
        `_handle_review_pipeline`/`_invoke_review_cli`, so an add-on client
        can drive this mode without a local checkout, identically to review.
        """
        workspace = msg.get("workspace")
        pipeline_config = msg.get("pipeline_config")
        if not workspace or not pipeline_config:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required fields: workspace, pipeline_config",
                },
            )
            return
        try:
            yaml_path = await _resolve_within_workspace(Path(workspace), pipeline_config)
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("pipeline_config"))
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve pipeline file: {exc}",
                },
            )
            return
        if await self._refused_during_upgrade(ws):
            return
        report = await asyncio.to_thread(_invoke_stub_run_cli, Path(workspace), yaml_path)
        if isinstance(report, _StubRunInvocationError):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": report.code,
                    "message": report.message,
                },
            )
            return
        await _send(
            ws,
            {
                "type": "stub_run_pipeline",
                "workspace": workspace,
                "pipeline_config": pipeline_config,
                "report": report,
            },
        )

    # ------------------------------------------------------------------
    # REQ-UI-022: Server-side workspace filesystem browser
    # ------------------------------------------------------------------

    async def _handle_workspace_browse(self, ws: ServerConnection, msg: dict) -> None:
        project_id = msg.get("project_id")
        if not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        try:
            project = self._project_registry.get(project_id)
        except KeyError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Project not found: {project_id!r}",
                },
            )
            return

        workspace_root = Path(project.workspace_path)
        raw_path: str = msg.get("path") or ""

        try:
            resolved = await _resolve_within_workspace(workspace_root, raw_path)
            browse_root = _containment_root(workspace_root, raw_path)
            browse_root_resolved = await asyncio.to_thread(browse_root.resolve)
        except _PathOutsideWorkspaceError:
            await _send(ws, _path_outside_workspace_error("path"))
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve path: {exc}",
                    "field": "path",
                },
            )
            return

        if not resolved.is_dir():
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "path is not a directory",
                    "field": "path",
                },
            )
            return

        try:
            children = await asyncio.to_thread(list, resolved.iterdir())
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to list directory: {exc}",
                    "field": "path",
                },
            )
            return

        dirs = sorted([c.name for c in children if c.is_dir()])
        files = sorted([c.name for c in children if c.is_file()])
        entries = [{"name": n, "kind": "dir"} for n in dirs] + [
            {"name": n, "kind": "file"} for n in files
        ]

        normalized_path = str(resolved.relative_to(browse_root_resolved))
        if normalized_path == ".":
            normalized_path = ""
        if browse_root != workspace_root:
            # An external config root is browsed through its logical address, so
            # the reply keeps naming `.artalized/...` as the client asked.
            normalized_path = f"{LOGICAL_CONFIG_PREFIX}/{normalized_path}".rstrip("/")

        await _send(
            ws,
            {
                "type": "workspace.browse",
                "path": normalized_path,
                "entries": entries,
            },
        )

    # ------------------------------------------------------------------
    # REQ-UI-026: Read .artalized/config.json models map for the editor
    # ------------------------------------------------------------------

    async def _handle_workspace_artalized_config(self, ws: ServerConnection, msg: dict) -> None:
        workspace = msg.get("workspace")
        if not workspace:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: workspace",
                    "field": "workspace",
                },
            )
            return

        config_path = config_root(workspace) / "config.json"
        if not config_path.exists():
            await _send(
                ws,
                {
                    "type": "workspace.artalized_config",
                    "models": {},
                    "config_keys": {},
                },
            )
            return

        try:
            raw = await asyncio.to_thread(config_path.read_text)
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Could not read .artalized/config.json: {exc}",
                },
            )
            return

        try:
            data = json.loads(raw)
        except Exception as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f".artalized/config.json is not valid JSON: {exc}",
                },
            )
            return

        models = data.get("models") or {}
        if not isinstance(models, dict):
            models = {}

        # REQ-UI-042: enumerate top-level scalar keys (excluding the reserved
        # `models` section) with their detected JSON scalar kind so the editor's
        # conditional-execution section can type-filter operators and pick a
        # value input. Non-scalar values (object/array/null) are not gateable by
        # REQ-PIPELINE-021 and are omitted.
        config_keys: dict[str, str] = {}
        if isinstance(data, dict):
            for key, value in data.items():
                if key == "models":
                    continue
                if isinstance(value, bool):
                    config_keys[key] = "boolean"
                elif isinstance(value, (int, float)):
                    config_keys[key] = "number"
                elif isinstance(value, str):
                    config_keys[key] = "string"

        await _send(
            ws,
            {
                "type": "workspace.artalized_config",
                "models": models,
                "config_keys": config_keys,
            },
        )

    # ------------------------------------------------------------------
    # REQ-CLI-011: Server lifecycle controls (admin restart)
    # ------------------------------------------------------------------

    def _is_workspace_owner(self, ws: ServerConnection, session: Session) -> bool:
        """Return whether the session may invoke admin lifecycle endpoints.

        REQ-CLI-011 AC-008: the workspace owner is identified by the
        ``owner_email`` configured at server startup. When no owner email is
        configured the server falls back to the trusted-local single-user
        contract, where the operator's own programs on this computer and the
        configured owner subject are the owner.

        REQ-PIPELINE-044 review finding #1: the synthetic no-auth ``anonymous``
        session never qualifies as the owner. An unauthenticated caller must
        not reach admin lifecycle endpoints even when ``owner_email`` is unset —
        no-auth widens "trusted local user" to "any process on loopback," which
        should not carry server-restart authority.
        """
        if self._is_anonymous_session(session):
            return False
        if self._owner_email is None:
            return self._resolve_is_owner(ws, session)
        return session.email is not None and session.email == self._owner_email

    async def _handle_admin_restart(self, ws: ServerConnection, msg: dict) -> None:
        session = self._authenticated[ws]
        if not self._is_workspace_owner(ws, session):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_authorized",
                    "message": "caller is not the workspace owner",
                },
            )
            return
        # The upgrade restarts the service itself; a restart in between would break it off.
        if await self._refused_during_upgrade(ws):
            return
        confirm = bool(msg.get("confirm", False))
        running = await asyncio.to_thread(self._list_active_runs)
        if running and not confirm:
            await _send(
                ws,
                {
                    "type": "restart_warning",
                    "running_pipelines": running,
                },
            )
            return
        if bool(msg.get("check_only", False)):
            # The caller restarts the process through its service manager and only needs the
            # running-pipelines gate evaluated; the server must not re-exec itself as well.
            await _send(ws, {"type": "admin_restart_allowed"})
            return
        await _send(ws, {"type": "admin_restart_initiated"})
        if self._on_restart_requested is not None:
            # The callback is responsible for the actual process re-exec.
            # It runs after the response is flushed so the CLI sees
            # ``admin_restart_initiated`` before the connection drops.
            self._on_restart_requested()

    def has_active_runs(self) -> bool:
        """Whether any run is active: the gate every restart of this server shares."""
        return bool(self._list_active_runs())

    def _list_active_runs(self) -> list[dict]:
        """The runs that a restart of this server would interrupt."""
        return self._run_monitor.list_active_runs(self._runner.driven_run_ids())

    # ------------------------------------------------------------------
    # Auth-mode reporting (read-only) and runtime-change refusal
    # ------------------------------------------------------------------

    async def _handle_server_info(self, ws: ServerConnection, msg: dict) -> None:
        """Report read-only server info, including the active auth mode.

        Authenticated clients read ``auth_mode`` to adapt their UI. This handler
        never mutates server state — the mode, the registration policy and both
        credential-path flags are fixed at startup.

        ``no_auth`` and ``dev_identities`` describe how the server establishes a
        caller's identity, which a client must be able to see rather than assume.
        A ``no_auth`` server issues one shared anonymous session with no email
        claim, so no connection on it can ever be classified as an add-on; a
        client whose whole purpose is to exhibit identity-derived behaviour has
        to be able to refuse such a server up front instead of narrating gates
        that cannot engage. ``dev_identities`` is the complementary
        signal: identities came from a local fixture, not from Google, so nothing
        observed here is evidence about a production deployment.

        ``server_pid`` and ``server_started_at`` (seconds since the epoch) identify the
        answering process, so ``artalized server restart`` can confirm a restart took effect.

        ``tunnel_status`` and ``tunnel_url`` expose the server-managed tunnel
        (REQ-PLATFORM-050) so another surface, such as a client or a future QR
        pairing flow, can retrieve the public address programmatically. The
        provider is read per request so a crash or restart shows up live.
        """
        tunnel = self._tunnel_state() if self._tunnel_state is not None else None
        await _send(
            ws,
            {
                "type": "server.info",
                "public_api_version": PUBLIC_API_VERSION,
                "auth_mode": self._auth_mode.value,
                "registration_policy": self._registration_policy.value,
                "no_auth": self._no_auth,
                "dev_identities": isinstance(self._verifier, DevIdentityVerifier),
                # Whether the server was started in remote-access mode (loopback
                # origin is never honoured as owner trust). Reported so a client
                # can surface the connection's real trust properties rather than
                # assuming the default trusted-local single-user contract.
                "remote_access": not self._trust_loopback,
                "tunnel_status": tunnel.status.value if tunnel is not None else "disabled",
                "tunnel_url": tunnel.url if tunnel is not None else None,
                # The pack-capability verb family's wire version, advertised so an
                # add-on built against a specific version can negotiate before its
                # first call rather than discovering the mismatch as a rejected
                # request.
                "pack_capability_api_version": PACK_CAPABILITY_API_VERSION,
                # Which process answered and when it started: an in-place restart keeps the
                # pid and moves the start time, a supervisor restart changes the pid.
                "server_pid": self._process_id,
                "server_started_at": self._started_at,
                # The longest a pipeline's state probe may run before it is stopped.
                "state_probe_timeout_seconds": STATE_PROBE_TIMEOUT_SECONDS,
            },
        )

    async def _handle_update_check(self, ws: ServerConnection, msg: dict) -> None:
        """Answer whether a newer server version exists and whether this caller can install it."""
        if self._server_updates is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "update_check_not_configured",
                    "message": "this server was started without an update check",
                },
            )
            return
        may_upgrade = await self._may_upgrade_server(ws)
        await _send(ws, await self._server_updates.reply(may_upgrade=may_upgrade))

    async def _handle_server_upgrade(self, ws: ServerConnection, msg: dict) -> None:
        """Upgrade this server to the newest version, for the owner in person only.

        The reply says that the upgrade has started, not how it ended: the client reads the result
        from ``update.check`` once it has reconnected.
        """
        if not await self._may_upgrade_server(ws):
            reply = upgrade_error("not_authorized", "only the owner of this server can upgrade it")
        elif self._server_updates is None:
            reply = upgrade_error(
                "upgrade_unavailable", "this server was started without an update check"
            )
        else:
            request = UpgradeRequest(
                target_version=msg.get("target_version"),
                client_public_api_major=msg.get("client_public_api_major"),
                confirmed=msg.get("confirm") is True,
            )
            reply = await self._server_updates.upgrade(request, self._list_active_runs)
        await _send(ws, reply)

    async def _may_upgrade_server(self, ws: ServerConnection) -> bool:
        """Whether this caller is the owner in person: no add-on and no anonymous session.

        Both can connect over loopback, which `_resolve_is_owner` alone takes for the owner.
        """
        session = self._request_session(ws)
        if self._is_anonymous_session(session):
            return False
        if await self._request_addon_identity(ws) is not None:
            return False
        return self._resolve_is_owner(ws, session)

    async def _handle_auth_mode_set(self, ws: ServerConnection, msg: dict) -> None:
        """Refuse any runtime auth-mode change with a structured error.

        There is intentionally no code path that mutates the auth mode: it is an
        operator-fixed deployment property. Changing it requires editing the
        server configuration and restarting the process.
        """
        await _send(
            ws,
            {
                "type": "error",
                "code": "restart_required",
                "message": (
                    "auth mode is fixed at startup and cannot be changed at runtime; "
                    "update the server configuration and restart the server"
                ),
            },
        )

    # ------------------------------------------------------------------
    # Mode-gated multi-user write access (owner identification, allowlist
    # access metadata, the multi-user-write toggle, and write enforcement)
    # ------------------------------------------------------------------

    def _is_localhost_connection(self, ws: ServerConnection) -> bool:
        """Return whether the connection originates from a loopback address.

        The host portion of the WebSocket ``remote_address`` is checked against
        the loopback set. Isolated as a method so tests can flip it to simulate
        a remote caller over the loopback test transport. This is the raw
        socket-level fact only -- it says nothing about whether that origin
        should be *trusted* as owner; see `_is_trusted_loopback_connection` for
        the trust decision every owner-gated call site actually consults.
        """
        remote = ws.remote_address
        host = remote[0] if remote else None
        return is_loopback_host(host)

    def _is_trusted_loopback_connection(self, ws: ServerConnection) -> bool:
        """Return whether ws's loopback origin should be honoured as owner trust.

        True only when the connection is genuinely loopback AND the server was
        not started in remote-access mode. Remote-access mode
        (`self._trust_loopback = False`) exists because every documented
        remote-access mechanism (Cloudflare Tunnel, Tailscale, plain WireGuard)
        forwards the remote connection to loopback on the server side, making a
        tunnelled caller indistinguishable from a genuine local process by
        socket address alone -- so once remote access is declared, loopback
        origin alone must never confer owner trust.

        A website in the operator's browser, a visitor that a proxy on this computer passed
        on and a sandboxed step with a network grant also arrive over loopback;
        `_note_connection_trust` recorded them when they connected.
        """
        return (
            self._is_localhost_connection(ws)
            and self._trust_loopback
            and ws not in self._untrusted_local_connections
        )

    def _accepts_anonymous(self, ws: ServerConnection) -> bool:
        """Whether *ws* may work without signing in: no-auth mode, and never for a sandboxed step."""
        return self._no_auth and ws not in self._untrusted_local_connections

    def _resolve_is_owner(self, ws: ServerConnection, session: Session | None) -> bool:
        """Resolve whether the connection's caller is the workspace owner."""
        return is_owner_caller(
            is_localhost=self._is_trusted_loopback_connection(ws),
            session_user_sub=session.user_sub if session is not None else None,
            owner_subject=self._owner_subject,
        )

    def _is_owner_person(self, ws: ServerConnection, session: Session | None) -> bool:
        """Resolve whether the caller is the workspace owner in person.

        An add-on on this computer passes the owner check as well, because it is a program of
        the owner. What it may do is limited to its grants, so it does not own anything.
        """
        return ws not in self._addon_sockets and self._resolve_is_owner(ws, session)

    async def _require_owner(self, ws: ServerConnection) -> Session | None:
        """Return the session when the caller is the owner, else reject.

        On rejection a structured ``not_authorized`` error is sent and ``None``
        is returned so the calling handler can early-return.
        """
        session = self._request_session(ws)
        if self._resolve_is_owner(ws, session):
            return session
        await _send(
            ws,
            {
                "type": "error",
                "code": "not_authorized",
                "message": "caller is not the workspace owner",
            },
        )
        return None

    def _record_write_decision_audit_event(
        self,
        *,
        caller_identity: str | None,
        allowed: bool,
        node_run_id: str | None,
    ) -> None:
        """Persist an audit event for an agent-thread write authorisation decision."""
        event = AuditEvent(
            id=str(uuid.uuid4()),
            event_type=("agent_thread.write_allowed" if allowed else "agent_thread.write_denied"),
            timestamp=canonicalize_timestamp(datetime.now(timezone.utc)),
            caller_identity=caller_identity,
            client_kind="server",
            source_endpoint="websocket",
            code=self._auth_mode.value,
            node_id=None,
            requested_resource=node_run_id,
        )
        self._store.save_audit_event(event)

    # ------------------------------------------------------------------
    # Governed add-on enforcement
    # ------------------------------------------------------------------

    async def _authorize_addon_request(
        self, ws: ServerConnection, identity: str, verb: str, msg: dict
    ) -> bool:
        """Evaluate one add-on request against its live grants.

        The grants come from the store on every call, through a memo the store's
        own grant generation invalidates. That is the kill switch: a revocation
        lands in the store, bumps the generation, and the very next request on
        the same, still-open connection reads the narrowed set and is denied. No
        reconnect and no token expiry are involved, because the token never
        carried the authorization in the first place.

        Returns whether the request may proceed; on denial a structured
        ``not_authorized`` error has already been sent.
        """
        scopes = await self._resolve_request_scopes(verb, msg)
        target_pack = await self._resolve_request_target_pack(verb, msg)
        grants = await self._addon_grants_for(identity)
        decision = evaluate_addon_request_scopes(verb, scopes, grants, target_pack)
        await asyncio.to_thread(
            self._record_addon_request_audit_event,
            identity=identity,
            verb=verb,
            decision=decision,
        )
        if decision.allowed:
            return True
        await _send(
            ws,
            {
                "type": "error",
                "code": "not_authorized",
                "reason": decision.reason,
                "message": decision.message,
                "verb": verb,
                "capability": decision.capability,
                "scope": decision.scope,
            },
        )
        return False

    async def _authorize_account_request(self, ws: ServerConnection, verb: str, msg: dict) -> bool:
        """Confine a signed-in person who is not the owner to the projects they may see.

        The owner may do everything. Verbs that administer the platform are refused by their
        own handlers. For every other verb the target is resolved the way it is for an add-on:
        from the handles the handler reads. Each target has to be a registered project that
        this person may see, so a request can never name a folder outside the projects, and
        changing content that a step or the platform runs stays with the owner.

        Returns whether the request may proceed; on denial the error has been sent.
        """
        session = self._authenticated.get(ws)
        if (
            self._resolve_is_owner(ws, session)
            or verb in UNSCOPED_VERBS
            or verb in OWNER_ONLY_VERBS
            or verb in ACCOUNT_VERBS_WITHOUT_PROJECT
        ):
            return True
        if verb not in OWNER_WRITE_VERBS:
            scopes = await self._resolve_request_scopes(verb, msg)
            if GLOBAL_SCOPE not in scopes and all(
                [await self._is_project_visible(ws, session, scope) for scope in scopes]
            ):
                return True
        await _send(
            ws,
            {
                "type": "error",
                "code": "not_authorized",
                "message": "this account may not use this request on this project",
                "verb": verb,
            },
        )
        return False

    async def _resolve_request_scopes(self, verb: str, msg: dict) -> list[str]:
        """Resolve every workspace scope *verb* targets in *msg*.

        Resolution is driven by the verb's declared scope sources rather than by
        whatever workspace handle the caller attached. A field the handler never
        dereferences is never the authorization scope, so a `project_id` bolted
        onto a request whose handler acts only on `pipeline_id` no longer stands
        in for the pipeline's real workspace.

        Every declared source present in the message is resolved and all of them
        are returned: when a verb legitimately accepts two handles they must both
        be covered, so pairing a granted handle with an ungranted one is a
        denial, not an admission.

        A verb that declares no source, or whose declared sources are absent or
        resolve to no known project, yields ``GLOBAL_SCOPE`` -- satisfied only by
        a global grant. Resolution therefore fails closed: an unresolvable target
        widens the grant a caller must hold, it never narrows it.
        """
        scopes: list[str] = []
        for source in scope_sources(verb):
            resolved = await self._resolve_scope_source(source, msg)
            if resolved is not None and resolved not in scopes:
                scopes.append(resolved)
        return scopes or [GLOBAL_SCOPE]

    async def _resolve_scope_source(self, source: ScopeSource, msg: dict) -> str | None:
        """Resolve one declared handle to a workspace scope, or ``None`` if absent.

        A handle that is present but resolves to no known project yields
        ``GLOBAL_SCOPE`` rather than ``None``, so an unknown target is never
        silently dropped from the set of scopes the grant must cover.
        """
        if source is ScopeSource.SUBSCRIPTION_SCOPE:
            return await self._resolve_subscription_scope(msg)
        value = msg.get(source.value)
        if not isinstance(value, str) or not value:
            return None
        if source is ScopeSource.PROJECT_ID:
            return value
        if source is ScopeSource.WORKSPACE_PATH:
            return await self._scope_for_workspace_path(value)
        if source is ScopeSource.PIPELINE_ID:
            return await self._scope_for_pipeline(value)
        if source is ScopeSource.RUN_ID:
            return await self._scope_for_run(value)
        return await self._scope_for_node_run(value)

    async def _resolve_subscription_scope(self, msg: dict) -> str | None:
        """Resolve the workspace behind a ``runs.subscribe`` scope/scope_id pair.

        All three documented subscription scopes are handled. The ``project``
        branch was missing, which sent every project-scope subscription to
        ``GLOBAL_SCOPE`` and forced operators to grant `read` on `*` for a
        subscription confined to one workspace. An unrecognised scope
        value still falls through to the fail-closed global scope.
        """
        scope = msg.get("scope")
        scope_id = msg.get("scope_id")
        if not isinstance(scope_id, str) or not scope_id:
            return None
        if scope == "project":
            return scope_id
        if scope == "pipeline":
            return await self._scope_for_pipeline(scope_id)
        if scope == "run":
            return await self._scope_for_run(scope_id)
        return None

    async def _resolve_request_target_pack(self, verb: str, msg: dict) -> str:
        """Resolve the pack a pack-qualified grant must cover for *verb*, or ``NO_PACK``.

        Driven by ``capabilities.pack_source`` rather than by any field the
        caller happens to attach: a verb with no declared pack dimension always
        resolves to ``NO_PACK`` regardless of what is in ``msg``, so a caller
        cannot manufacture pack coverage by adding a field a handler never
        reads (REQ-SERVER-033 AC-002 / AC-003).
        """
        source = pack_source(verb)
        if source is None:
            return NO_PACK
        if source is PackSource.MESSAGE_PACK:
            pack = msg.get("pack")
            return pack if isinstance(pack, str) and pack else NO_PACK
        pipeline_id = msg.get("pipeline_id")
        if (not isinstance(pipeline_id, str) or not pipeline_id) and verb == "runs.continue":
            pipeline_id = await self._pipeline_id_for_run(msg.get("run_id"))
        if not isinstance(pipeline_id, str) or not pipeline_id:
            return NO_PACK
        return await self._pack_for_pipeline(pipeline_id)

    async def _pipeline_id_for_run(self, run_id: object) -> str | None:
        """Return the pipeline id of the run *run_id* names, or ``None`` when it names none."""
        if not isinstance(run_id, str) or not run_id:
            return None
        run = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
        return run.get("pipeline_id") if run is not None else None

    async def _pack_for_pipeline(self, pipeline_id: str) -> str:
        """Resolve the pack *pipeline_id* was installed from, or ``NO_PACK``.

        Reads the registry's own record -- server-side provenance set once at
        registration (`_reconcile_pack_pipelines` for a pack install,
        unset for a manual `register_pipeline` call) -- never a pack the
        caller names on the request. Memoized with no generation guard: pack
        provenance is written once and never rewritten by a later
        `save_pipeline` call, so it cannot go stale under an unguarded cache.
        """
        cached = self._pipeline_pack_cache.get(pipeline_id)
        if cached is not None:
            return cached
        try:
            record = await asyncio.to_thread(self._registry.get, pipeline_id)
        except PipelineNotFoundError:
            return NO_PACK
        pack = record.pack or NO_PACK
        self._pipeline_pack_cache[pipeline_id] = pack
        return pack

    # ------------------------------------------------------------------
    # Governed add-on enforcement: the egress (server-push) direction
    # ------------------------------------------------------------------

    async def _authorized_recipients(
        self, connections: Iterable[ServerConnection], message: dict
    ) -> dict[ServerConnection, str]:
        """Drop add-on recipients that may not read the event's workspace.

        Authorization governs what an add-on may *observe*, not only what it may
        request. Without this, a zero-grant add-on received every ``hitl.pending``
        on the server the moment it authenticated, and a subscription established
        while granted kept streaming after the grant was revoked.

        Grants are re-read at push time, from the same store the request path
        reads, so a revocation stops the stream on the next event rather than at
        disconnect. A person who is not the owner receives the events of the
        projects they may see. The owner's connections are returned untouched, and
        the scope lookup is skipped entirely when every recipient is the owner --
        which is every push on a server that one person uses without add-ons.

        Returns each recipient with the ``user_sub`` of the person the event is
        meant for. A session can end during the awaits here, or another person can
        sign in, so the result is checked against the signed-in people once more.

        An unauthenticated recipient receives nothing at all, which is already
        the stated rule for ``broadcast``: a socket that ended its session holds
        no principal to authorize against, so it cannot be treated as a
        first-party one.
        """
        people = self._signed_in_people(connections)
        addon_recipients = {}
        for ws in people:
            # A connection that signs out before its lookup has no classification, but an
            # add-on can sign in again on it before the event is sent.
            identity = await self._addon_identity_for(ws) or self._addon_sockets.get(ws)
            if identity is not None:
                addon_recipients[ws] = identity
        confined_people = [
            ws
            for ws in people.keys() - addon_recipients.keys()
            if not self._resolve_is_owner(ws, self._authenticated.get(ws))
        ]
        allowed = people.keys() - addon_recipients.keys() - set(confined_people)
        is_confined = bool(addon_recipients or confined_people)
        scope = await self._resolve_event_scope(message) if is_confined else GLOBAL_SCOPE
        for ws in confined_people:
            if scope == GLOBAL_SCOPE or await self._is_project_visible(
                ws, self._authenticated.get(ws), scope
            ):
                allowed.add(ws)
        # One grant read per identity per push rather than per recipient: the
        # memo below is shared across the recipients of this event.
        for ws, identity in addon_recipients.items():
            if await self._addon_may_read(identity, scope):
                allowed.add(ws)
        return {
            ws: user_sub
            for ws, user_sub in people.items()
            if ws in allowed and self._is_signed_in_as(ws, user_sub)
        }

    def _signed_in_people(
        self, connections: Iterable[ServerConnection]
    ) -> dict[ServerConnection, str]:
        """Map each signed-in connection to the ``user_sub`` of the person on it."""
        return {
            ws: self._authenticated[ws].user_sub for ws in connections if ws in self._authenticated
        }

    def _is_signed_in_as(self, ws: ServerConnection, user_sub: str) -> bool:
        session = self._authenticated.get(ws)
        return session is not None and session.user_sub == user_sub

    async def _send_to_recipients(
        self, recipients: dict[ServerConnection, str], message: dict
    ) -> None:
        """Send *message* to each connection on which its recipient is still signed in."""
        data = json.dumps(message)

        async def send(ws: ServerConnection, user_sub: str) -> None:
            # `gather` starts the sends as tasks, so another person can sign in first.
            if self._is_signed_in_as(ws, user_sub):
                await ws.send(data)

        await asyncio.gather(
            *(send(ws, user_sub) for ws, user_sub in recipients.items()),
            return_exceptions=True,
        )

    async def _addon_may_read(self, identity: str, scope: str) -> bool:
        """Return whether *identity* currently holds ``read`` covering *scope*."""
        grants = await self._addon_grants_for(identity)
        return holds_read_grant(grants, scope)

    async def _addon_grants_for(self, identity: str) -> list[AddonGrantRow]:
        """Return *identity*'s grants, memoized against the store's generation.

        The egress filter runs on the hottest push path in the server: every
        ``node.output_chunk`` of a streaming run reached it, and an uncached
        lookup turned each chunk into a serialized SQLite read inside the poll
        loop, delaying first-party subscribers as well.

        The memo does not weaken the kill switch. Every grant mutation bumps
        ``addon_grant_generation`` in the same store call that changes the row,
        so a revocation invalidates the memo it would otherwise hide: the very
        next request and the very next push both re-read. The store therefore
        remains the single source of truth for authorization state -- this is a
        cache of one query's result, not a second place a decision is made.
        """
        generation = self._store.addon_grant_generation
        cached = self._addon_grant_cache.get(identity)
        if cached is not None and cached[0] == generation:
            return cached[1]
        grants = await asyncio.to_thread(self._store.list_addon_grants, identity)
        self._addon_grant_cache[identity] = (generation, grants)
        return grants

    async def _connection_may_read_scope(self, ws: ServerConnection, scope: str) -> bool:
        """Return whether *ws* may observe events for *scope*.

        Always true for a first-party connection; an add-on connection is checked
        against its live grants. False for a connection whose session has ended.
        """
        identity = await self._addon_identity_for(ws)
        may_read = identity is None or await self._addon_may_read(identity, scope)
        return may_read and ws in self._authenticated

    async def _resolve_event_scope(self, message: dict) -> str:
        """Resolve the workspace a server-pushed event belongs to.

        Unlike a request, every handle here is server-produced, so the most
        direct one wins: an event that already names its project needs no
        dereference. An event that names no resolvable handle falls back to
        ``GLOBAL_SCOPE``, which only a global grant may observe.

        Which branch each pushed event actually takes, since the priority order
        is not obvious from the emit sites: ``run_state_changed`` carries a
        ``pipeline_id`` and resolves through ``_scope_for_pipeline``, while
        ``node_run_state_changed`` and ``node.output_chunk`` carry a ``run_id``
        that outranks their ``node_run_id``. Every branch funnels into
        ``_scope_for_pipeline``, which is where the memo lives.
        """
        project_id = message.get("project_id")
        if isinstance(project_id, str) and project_id:
            return project_id
        pipeline_id = message.get("pipeline_id")
        if isinstance(pipeline_id, str) and pipeline_id:
            return await self._scope_for_pipeline(pipeline_id)
        run_id = message.get("run_id")
        if isinstance(run_id, str) and run_id:
            return await self._scope_for_run(run_id)
        node_run_id = message.get("node_run_id")
        if isinstance(node_run_id, str) and node_run_id:
            return await self._scope_for_node_run(node_run_id)
        return GLOBAL_SCOPE

    async def _push_to_subscribers(self, connections: set[ServerConnection], message: dict) -> None:
        """Push *message* to *connections*, filtered by live add-on grants."""
        if not connections:
            return
        recipients = await self._authorized_recipients(set(connections), message)
        await self._send_to_recipients(recipients, message)

    async def _drop_unreadable_addon_subscriptions(self, identity: str) -> None:
        """Tear down subscriptions *identity* may no longer read.

        Push-time filtering already stops the events; dropping the registration
        as well means a revoked add-on leaves no live subscription behind for the
        poll loop to evaluate, so revocation is a kill switch rather than a
        silent mute. Each subscription key is resolved to its workspace and
        re-checked against the identity's remaining grants, which also keeps a
        merely *narrowed* grant honest: the scopes it still covers survive.
        """
        connections = self._sockets_bound_to_addon(identity)
        if not connections:
            return
        tiers = (
            (self._project_subs, self._scope_for_project_key),
            (self._pipeline_subs, self._scope_for_pipeline),
            (self._run_subs, self._scope_for_run),
            (self._pack_subs, self._scope_for_pack_key),
        )
        for subs_dict, resolve_scope in tiers:
            for key in list(subs_dict):
                scope = await resolve_scope(key)
                if await self._addon_may_read(identity, scope):
                    continue
                subs_dict[key] -= connections
                if not subs_dict[key]:
                    del subs_dict[key]
                    # A pack key's watch baseline is meaningless once the key is
                    # gone, and it must not survive to baseline a later
                    # subscriber against a state that subscriber never saw.
                    self._known_pack_watch_fingerprints.pop(key, None)
                    self._pack_watch_failures.pop(key, None)
        self._prune_known_states()

    def _unbind_addon_connections(self, identity: str) -> set[ServerConnection]:
        """End the sign-in of every open connection of a withdrawn add-on and return them.

        Withdrawal must never widen an add-on's reach. Releasing the connection
        instead of ending it promoted a still-open add-on socket to an
        unconfined first-party principal, so an operator withdrawing a
        misbehaving add-on granted it everything it had just been denied.
        Withdrawal therefore terminates: the subscriptions the session
        established are dropped here, and the caller removes the stored sessions
        and closes the sockets.

        The sockets are found through the lifetime add-on record as well as the
        session, so an add-on that sends ``logout`` immediately before an operator
        withdraws it cannot hide from termination, and neither can a connection
        that signed in before the identity was registered.
        """
        connections = self._sockets_bound_to_addon(identity) | {
            ws for ws, session in self._authenticated.items() if session.email == identity
        }
        for connection in connections:
            self._remove_subscriptions(connection)
            self._authenticated.pop(connection, None)
            self._addon_connections.pop(connection, None)
        return connections

    async def _remove_addon_sessions(self, identity: str) -> bool:
        """Remove every stored session of *identity*; ``False`` when the database is locked.

        The caller holds ``_session_writes``. One that changes the registry after the
        removal keeps holding it until then, so no sign-in stores a session in between.
        """
        removed = True
        try:
            await asyncio.to_thread(self._session_store.revoke_for_email, identity)
        except sqlite3.OperationalError as error:
            _logger.warning("could not remove the sessions of add-on %s: %s", identity, error)
            removed = False
        return removed

    def _sockets_bound_to_addon(self, identity: str) -> set[ServerConnection]:
        """Every open socket ever bound to *identity* as an add-on principal."""
        return {ws for ws, bound in self._addon_sockets.items() if bound == identity}

    async def _scope_for_project_key(self, project_id: str) -> str:
        """A project-scope subscription key is already the workspace scope."""
        return project_id

    async def _scope_for_node_run(self, node_run_id: str) -> str:
        pipeline_id = self._node_run_pipeline_cache.get(node_run_id)
        if pipeline_id is None:
            pipeline_id = await asyncio.to_thread(
                self._run_monitor.get_pipeline_id_for_node_run, node_run_id
            )
            if pipeline_id is None:
                return GLOBAL_SCOPE
            self._node_run_pipeline_cache[node_run_id] = pipeline_id
        return await self._scope_for_pipeline(pipeline_id)

    async def _scope_for_workspace_path(self, workspace_path: str) -> str:
        project = await asyncio.to_thread(self._store.get_project_by_workspace_path, workspace_path)
        return project.id if project is not None else GLOBAL_SCOPE

    async def _scope_for_pipeline(self, pipeline_id: str) -> str:
        """Resolve the project that owns *pipeline_id*, memoized per generation.

        The generation is read *before* the first await and stored with the
        result, which is what makes the memo safe under concurrency: a
        registration that moves the pipeline while this resolution is in flight
        bumps the counter, so the value written afterwards is already keyed to a
        superseded generation and the next lookup re-resolves. Clearing the cache
        on registration instead would let the late write resurrect the
        pre-registration scope permanently -- a fail-open authorization decision
        on both ingress and egress.
        """
        generation = self._store.workspace_mapping_generation
        cached = self._pipeline_scope_cache.get(pipeline_id)
        if cached is not None and cached[0] == generation:
            return cached[1]
        project = await self._resolve_project_for_pipeline(pipeline_id)
        if project is None:
            return GLOBAL_SCOPE
        self._pipeline_scope_cache[pipeline_id] = (generation, project.id)
        return project.id

    async def _scope_for_run(self, run_id: str) -> str:
        pipeline_id = self._run_pipeline_cache.get(run_id)
        if pipeline_id is None:
            run = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
            if run is None:
                return GLOBAL_SCOPE
            pipeline_id = run.get("pipeline_id")
            if not pipeline_id:
                return GLOBAL_SCOPE
            self._run_pipeline_cache[run_id] = pipeline_id
        return await self._scope_for_pipeline(pipeline_id)

    def _record_addon_request_audit_event(
        self, *, identity: str, verb: str, decision: AuthorizationDecision
    ) -> None:
        """Persist an audit event for one add-on authorization decision.

        Both outcomes are recorded, so the trail shows what an add-on actually
        did as well as what it was refused. The acting identity, the verb, the
        target workspace and the allow/deny outcome are all attributable from a
        single row.

        The decision code goes in the dedicated ``reason`` column, never in
        ``node_id``: that column names a pipeline node everywhere else it is
        produced and rendered, so borrowing it would make the trail unqueryable
        by reason and show 'capability_not_granted' under a node heading. No
        pipeline node is involved in an authorization decision, so ``node_id``
        stays NULL here.
        """
        event = AuditEvent(
            id=str(uuid.uuid4()),
            event_type=("addon.request_allowed" if decision.allowed else "addon.request_denied"),
            timestamp=canonicalize_timestamp(datetime.now(timezone.utc)),
            caller_identity=identity,
            client_kind="addon",
            source_endpoint="websocket",
            code=verb,
            node_id=None,
            requested_resource=decision.scope,
            reason=decision.reason,
        )
        self._store.save_audit_event(event)

    async def _resolve_project_for_pipeline(self, pipeline_id: str) -> Project | None:
        """Resolve the owning project for a pipeline id (via its workspace path)."""
        pipeline = await asyncio.to_thread(self._store.get_pipeline, pipeline_id)
        if pipeline is None:
            return None
        return await asyncio.to_thread(
            self._store.get_project_by_workspace_path, pipeline.workspace_path
        )

    async def _authorize_agent_thread_write(
        self, ws: ServerConnection, item: HitLItem
    ) -> dict | None:
        """Authorise a human authoring a prompt to the agent thread, and audit the decision.

        Returns ``None`` when the write is permitted; otherwise returns a
        structured ``error`` envelope to send.
        """
        session = self._request_session(ws)
        denial = await self._agent_thread_write_denial(ws, item.pipeline_id)
        await asyncio.to_thread(
            self._record_write_decision_audit_event,
            caller_identity=session.user_sub if session is not None else None,
            allowed=denial is None,
            node_run_id=item.node_run_id,
        )
        return denial

    async def _agent_thread_write_denial(
        self, ws: ServerConnection, pipeline_id: str
    ) -> dict | None:
        """Return why the caller may not write to the agent of *pipeline_id*, or ``None``.

        Enforcement is mode-gated:

        - The workspace owner may always author.
        - In ``oauth-personal`` mode no non-owner may author (no override).
        - In ``api-key`` mode a non-owner may author only when the
          server-instance-wide multi-user-write toggle is on AND the caller is
          an allowlisted ``read-write`` participant of the owning project.
        """
        session = self._request_session(ws)
        if self._resolve_is_owner(ws, session):
            return None
        if self._auth_mode == AuthMode.OAUTH_PERSONAL:
            return {
                "type": "error",
                "code": "not_authorized",
                "message": (
                    "only the workspace owner may author prompts in oauth-personal mode; "
                    "multi-user write is disabled and cannot be overridden"
                ),
            }
        if not await asyncio.to_thread(self._store.get_multi_user_write):
            return {
                "type": "error",
                "code": "not_authorized",
                "message": (
                    "multi-user write is disabled for this workspace; enable it with "
                    "`artalized workspace multi-user-write enable`"
                ),
            }
        return await self._authorize_allowlisted_writer(session, pipeline_id)

    async def _may_answer_run(self, ws: ServerConnection, run_id: str) -> bool:
        """Return whether the caller may answer the questions of *run_id*.

        For showing the right controls only. Every answer is authorised on its own.
        """
        run = await asyncio.to_thread(self._run_monitor.get_run_raw, run_id)
        pipeline_id = run["pipeline_id"] if run is not None else ""
        return await self._agent_thread_write_denial(ws, pipeline_id) is None

    def _requesting_subject(self, ws: ServerConnection) -> str | None:
        session = self._request_session(ws)
        return session.user_sub if session is not None else None

    async def _describe_answer_authors(
        self, ws: ServerConnection, items: Iterable[HitLItem]
    ) -> dict[str, dict]:
        """Describe, by subject, who answered *items*: a name to show, and whether it is the caller.

        The owner has more than one subject: the Google account and the local sign-in.
        """
        subjects = {item.answered_by for item in items if item.answered_by}
        if not subjects:
            return {}
        names = await asyncio.to_thread(self._session_store.emails_by_subject, subjects)
        own_subjects = {self._requesting_subject(ws)}
        owner_subjects = {self._owner_subject, _LOCAL_OWNER_USER_SUB, _ANONYMOUS_USER_SUB}
        if self._is_owner_person(ws, self._request_session(ws)):
            own_subjects |= owner_subjects
        return {
            subject: {
                "display_name": names.get(subject),
                "is_owner": subject in owner_subjects,
                "is_you": subject in own_subjects,
            }
            for subject in subjects
        }

    async def _authorize_allowlisted_writer(
        self, session: Session | None, pipeline_id: str
    ) -> dict | None:
        """Permit a non-owner write only for an allowlisted read-write participant.

        Returns ``None`` when permitted; otherwise a structured ``error`` envelope.
        """
        email = session.email if session is not None else None
        if not email:
            return {
                "type": "error",
                "code": "not_authorized",
                "message": "caller is not an allowlisted read-write participant",
            }
        project = await self._resolve_project_for_pipeline(pipeline_id)
        if project is None:
            return {
                "type": "error",
                "code": "not_authorized",
                "message": "caller is not an allowlisted read-write participant",
            }
        entry = await asyncio.to_thread(self._store.get_allowlist_entry, project.id, email)
        if entry is None or entry.access != AccessLevel.READ_WRITE.value:
            return {
                "type": "error",
                "code": "not_authorized",
                "message": "caller is not an allowlisted read-write participant",
            }
        return None

    # ------------------------------------------------------------------
    # Per-project visibility allowlist enforcement (read/trigger surfaces)
    # ------------------------------------------------------------------

    async def _is_project_visible(
        self, ws: ServerConnection, session: Session | None, project_id: str
    ) -> bool:
        """Return whether *session* may see or operate on *project_id*.

        The workspace owner -- resolved the same way as every other
        authorization gate in this file (``_resolve_is_owner``, backed by
        ``is_owner_caller``'s unconditional loopback/``owner_subject``
        trust) -- always sees and may operate on every project regardless
        of allowlist content. This mirrors ``_authorize_write_decision``'s
        ordering exactly: the owner check runs first and short-circuits
        before any allowlist lookup. Without this, the default single-owner
        deployment's offline/loopback session (``email=None``) would be
        unconditionally denied the moment a project gained its first
        allowlist entry, even though the owner remains trusted for writes
        and admin operations.

        A project with no rows in ``allowlist_entries`` is open to every
        authenticated client -- the backward-compatible default (AC-001),
        matching ``Store.list_allowlist_entries`` returning ``[]``. A project
        with at least one entry is restricted to the emails present, keyed
        the same way as the write-path gate (``_authorize_allowlisted_writer``
        above): primary match on ``session.email``.
        """
        if self._resolve_is_owner(ws, session):
            return True
        entries = await asyncio.to_thread(self._store.list_allowlist_entries, project_id)
        if not entries:
            return True
        email = session.email if session is not None else None
        if not email:
            return False
        address = normalized_email(email)
        return any(normalized_email(entry.email) == address for entry in entries)

    async def _authorize_project_visibility(
        self, ws: ServerConnection, session: Session | None, project_id: str
    ) -> dict | None:
        """Permit access to *project_id* only for a visible (or open) caller.

        Returns ``None`` when permitted; otherwise a structured ``error``
        envelope consistent with the existing ``not_authorized`` shape
        (AC-002). Used by surfaces that target exactly one project
        (``list_pipelines`` with ``project_id``, ``trigger_pipeline``,
        project-scoped ``runs.subscribe``); ``list_projects`` and
        ``list_pipelines`` without ``project_id`` instead call
        ``_is_project_visible`` directly to filter their aggregate lists.
        """
        if await self._is_project_visible(ws, session, project_id):
            return None
        return {
            "type": "error",
            "code": "not_authorized",
            "message": "caller is not allowlisted for this project",
        }

    async def _filter_pipelines_by_project_visibility(
        self, ws: ServerConnection, session: Session | None, pipelines: list
    ) -> list:
        """Filter *pipelines* to those whose owning project is visible to *session*.

        Used by ``list_pipelines`` when called with no ``project_id`` (an
        aggregate listing across every registered project). A pipeline whose
        workspace has no matching project record is left in unchanged --
        project visibility has nothing to enforce there.
        """
        visibility_cache: dict[str, bool] = {}
        visible_pipelines = []
        for pipeline in pipelines:
            project = await asyncio.to_thread(
                self._store.get_project_by_workspace_path, pipeline.workspace_path
            )
            if project is None:
                visible_pipelines.append(pipeline)
                continue
            is_visible = visibility_cache.get(project.id)
            if is_visible is None:
                is_visible = await self._is_project_visible(ws, session, project.id)
                visibility_cache[project.id] = is_visible
            if is_visible:
                visible_pipelines.append(pipeline)
        return visible_pipelines

    async def _handle_accounts_list(self, ws: ServerConnection, msg: dict) -> None:
        """Report who may sign in, who is signed in and who is connected.

        Add-ons are left out; ``list_addons`` reports those. So is the connection that asks.
        """
        if await self._require_owner(ws) is None:
            return
        addons = {
            normalized_email(row.identity)
            for row in await asyncio.to_thread(self._store.list_addon_identities)
        }
        sign_ins = await asyncio.to_thread(self._session_store.sign_ins)
        decisions = await asyncio.to_thread(self._store.account_access)
        connections = [
            AccountConnection(
                user_sub=session.user_sub,
                email=session.email,
                connected_at=self._connected_at[connection],
                is_remote=not self._is_direct_local_connection(connection),
            )
            for connection, session in self._authenticated.items()
            if connection is not ws and connection in self._connected_at
        ]

        def is_person(email: str | None) -> bool:
            return email is None or normalized_email(email) not in addons

        await _send(
            ws,
            {
                "type": "accounts",
                "remote_access": not self._trust_loopback,
                "accounts": list_accounts(
                    owner_subject=self._owner_subject,
                    owner_email=self._owner_email,
                    configured=self._allowed_accounts.emails if self._allowed_accounts else (),
                    decisions=decisions,
                    sign_ins=[row for row in sign_ins if is_person(row.email)],
                    connections=[row for row in connections if is_person(row.email)],
                ),
                "requests": await self._waiting_account_requests(),
            },
        )

    async def _handle_account_add(self, ws: ServerConnection, msg: dict) -> None:
        """Let an account sign in, from now on and without a restart."""
        session = await self._require_owner(ws)
        if session is None:
            return
        email = msg.get("email")
        invalid = await self._refused_account(email)
        if invalid is not None:
            await _send(ws, invalid)
            return
        await asyncio.to_thread(self._store.set_account_access, email, AccountAccess.ALLOWED)
        await self._record_account_event("account.allowed", session, email)
        await _send(ws, {"type": "account_added", "email": normalized_email(email)})
        await self._publish_account_requests()

    async def _handle_account_remove(self, ws: ServerConnection, msg: dict) -> None:
        """Refuse an account from now on, and end its sign-ins and connections."""
        session = await self._require_owner(ws)
        if session is None:
            return
        email = msg.get("email")
        invalid = await self._refused_account(email)
        if invalid is None and await self._is_owner_email_address(email):
            invalid = {
                "type": "error",
                "code": "account_is_owner",
                "message": (
                    "the owner of the server cannot be removed; "
                    "account_sign_out ends the owner's sign-ins"
                ),
            }
        if invalid is not None:
            await _send(ws, invalid)
            return
        # First the decision, so that a sign-in under way is refused when it binds.
        await asyncio.to_thread(self._store.set_account_access, email, AccountAccess.REMOVED)
        await self._record_account_event("account.removed", session, email)
        await self._end_account_sign_ins(ws, email, "account_removed", CLOSE_ACCOUNT_REMOVED)
        await self._publish_account_requests()

    async def _handle_account_sign_out(self, ws: ServerConnection, msg: dict) -> None:
        """End the sign-ins and connections of an account that may sign in again."""
        session = await self._require_owner(ws)
        if session is None:
            return
        email = msg.get("email")
        invalid = await self._refused_account(email)
        if invalid is not None:
            await _send(ws, invalid)
            return
        await self._record_account_event("account.signed_out", session, email)
        await self._end_account_sign_ins(ws, email, "account_signed_out", CLOSE_ACCOUNT_SIGNED_OUT)

    async def _handle_account_request_ignore(self, ws: ServerConnection, msg: dict) -> None:
        """Take a request off the owner's list; the account stays refused."""
        if await self._require_owner(ws) is None:
            return
        email = msg.get("email")
        invalid = await self._refused_account(email)
        if invalid is None and not await asyncio.to_thread(
            self._store.ignore_account_request, email
        ):
            invalid = {
                "type": "error",
                "code": "account_request_not_found",
                "message": f"no request of {normalized_email(email)} is waiting",
                "field": "email",
            }
        if invalid is not None:
            await _send(ws, invalid)
            return
        await _send(ws, {"type": "account_request_ignored", "email": normalized_email(email)})
        await self._publish_account_requests()

    async def _handle_accounts_subscribe(self, ws: ServerConnection, msg: dict) -> None:
        """Tell this connection of the owner about requests, now and whenever they change."""
        if await self._require_owner(ws) is None:
            return
        self._account_subs.add(ws)
        await _send(
            ws, {"type": "accounts.subscribed", "requests": await self._waiting_account_requests()}
        )

    async def _waiting_account_requests(self) -> list[dict]:
        return [asdict(row) for row in await asyncio.to_thread(self._store.account_requests)]

    async def _publish_account_requests(self) -> None:
        if not self._account_subs:
            return
        event = {
            "type": "account_requests_changed",
            "requests": await self._waiting_account_requests(),
        }
        await asyncio.gather(
            *(_send(connection, event) for connection in self._account_subs),
            return_exceptions=True,
        )

    async def _refused_account(self, email: object) -> dict | None:
        """Return the error for an *email* that names no person's account, else ``None``."""
        error = None
        if not isinstance(email, str) or not email.strip():
            error = {
                "type": "error",
                "code": "missing_field",
                "message": "Missing required field: email",
                "field": "email",
            }
        elif not _EMAIL_ADDRESS.fullmatch(email.strip()):
            error = {
                "type": "error",
                "code": "invalid_email",
                "message": f"not an email address: {email!r}",
                "field": "email",
            }
        else:
            addons = await asyncio.to_thread(self._store.list_addon_identities)
            if normalized_email(email) in {normalized_email(row.identity) for row in addons}:
                error = {
                    "type": "error",
                    "code": "account_is_addon",
                    "message": f"{email} is an add-on; manage it with `artalized addon`",
                }
        return error

    async def _is_owner_email_address(self, email: str) -> bool:
        address = normalized_email(email)
        if self._owner_email is not None and normalized_email(self._owner_email) == address:
            return True
        if self._owner_subject is None:
            return False
        sign_ins = await asyncio.to_thread(self._session_store.sign_ins)
        return any(
            row.user_sub == self._owner_subject
            and row.email is not None
            and normalized_email(row.email) == address
            for row in sign_ins
        )

    async def _end_account_sign_ins(
        self, ws: ServerConnection, email: str, reply_type: str, close_code: int
    ) -> None:
        """End every saved sign-in and open connection of *email*, and report how many."""
        address = normalized_email(email)
        async with self._session_writes:
            tokens = await asyncio.to_thread(self._session_store.revoke_account, address)
        # After the sessions are gone: one that was bound before is found here, and one that
        # binds later is refused.
        connections = {
            connection
            for connection, session in self._authenticated.items()
            if session.email is not None and normalized_email(session.email) == address
        }
        for connection in connections:
            self._remove_subscriptions(connection)
            self._authenticated.pop(connection, None)
            self._addon_connections.pop(connection, None)
        await asyncio.gather(
            *(connection.close(close_code, reply_type) for connection in connections - {ws}),
            return_exceptions=True,
        )
        await _send(
            ws,
            {
                "type": reply_type,
                "email": address,
                "ended_sign_ins": len(tokens),
                "closed_connections": len(connections),
            },
        )
        if ws in connections:
            # Last, so that the requester still gets the reply.
            await ws.close(close_code, reply_type)

    async def _record_account_event(
        self, event_type: str, caller: Session, email: str | None
    ) -> None:
        """Write to the audit trail who signed in, or what the owner did about an account."""
        event = AuditEvent(
            id=str(uuid.uuid4()),
            event_type=event_type,
            timestamp=canonicalize_timestamp(datetime.now(timezone.utc)),
            caller_identity=caller.email or caller.user_sub,
            client_kind="server",
            source_endpoint="websocket",
            code=None,
            node_id=None,
            requested_resource=normalized_email(email) if email else None,
        )
        await asyncio.to_thread(self._store.save_audit_event, event)

    async def _handle_allowlist_add(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        project_id = msg.get("project_id")
        email = msg.get("email")
        invalid = _validate_allowlist_target(project_id, email)
        if invalid is not None:
            await _send(ws, invalid)
            return
        await asyncio.to_thread(self._store.add_allowlist_entry, project_id, email)
        await _send(
            ws,
            {
                "type": "allowlist_added",
                "project_id": project_id,
                "email": email,
            },
        )

    async def _handle_allowlist_remove(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        project_id = msg.get("project_id")
        email = msg.get("email")
        invalid = _validate_allowlist_target(project_id, email)
        if invalid is not None:
            await _send(ws, invalid)
            return
        was_listed = await asyncio.to_thread(self._store.remove_allowlist_entry, project_id, email)
        remaining = await asyncio.to_thread(self._store.list_allowlist_entries, project_id)
        await _send(
            ws,
            {
                "type": "allowlist_removed",
                "project_id": project_id,
                "email": email,
                # Without entries a project is open to every account that may sign in.
                "opened_to_all": was_listed and not remaining,
            },
        )

    async def _handle_list_allowlist(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        project_id = msg.get("project_id")
        if not isinstance(project_id, str) or not project_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: project_id",
                    "field": "project_id",
                },
            )
            return
        entries = await asyncio.to_thread(self._store.list_allowlist_entries, project_id)
        await _send(
            ws,
            {
                "type": "allowlist",
                "project_id": project_id,
                "entries": [
                    {
                        "email": entry.email,
                        "subject": entry.subject or "",
                        "access": entry.access,
                        "added_at": entry.added_at,
                    }
                    for entry in entries
                ],
            },
        )

    async def _handle_allowlist_set_access(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        project_id = msg.get("project_id")
        email = msg.get("email")
        access_raw = msg.get("access")
        invalid = _validate_allowlist_target(project_id, email)
        if invalid is not None:
            await _send(ws, invalid)
            return
        try:
            access = parse_access(access_raw) if isinstance(access_raw, str) else None
        except AccessValueError:
            access = None
        if access is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_access_value",
                    "message": (
                        f"access must be one of {AccessLevel.READ_ONLY.value}|"
                        f"{AccessLevel.READ_WRITE.value}, got {access_raw!r}"
                    ),
                    "field": "access",
                },
            )
            return
        updated = await asyncio.to_thread(
            self._store.set_allowlist_access, project_id, email, access
        )
        if not updated:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_in_allowlist",
                    "message": f"{email} is not on the allowlist for project {project_id}",
                    "field": "email",
                },
            )
            return
        await _send(
            ws,
            {
                "type": "allowlist_access_set",
                "project_id": project_id,
                "email": email,
                "access": access.value,
            },
        )

    # ------------------------------------------------------------------
    # Add-on registry and capability grant administration (owner-only)
    # ------------------------------------------------------------------

    async def _handle_addon_register(self, ws: ServerConnection, msg: dict) -> None:
        """Admit an identity to the add-on namespace and issue its credential.

        When a manifest is submitted it is validated *before* any side effect:
        a malformed manifest, or one targeting a public API major this server
        does not serve, is refused with a structured error and nothing is
        stored. Storing the manifest grants nothing -- it is the add-on's
        capability request, kept for the operator to read next to the grants
        the identity actually holds.

        Registration issues the add-on's credential and returns its plaintext
        exactly once in the reply; only a digest is stored. Re-registering
        rotates it: the previous credential stops authenticating immediately.

        The reply also carries the pack-dependency report when the manifest
        declared one, answering the operator's real question -- will this add-on
        work here -- at the one moment the prerequisite is easiest to act on. The
        report is an observation: an unserved dependency neither fails the
        registration nor withholds the credential, and neither does a report
        that could not be produced at all -- such a failure leaves
        `pack_dependency_report` null and names itself on
        `pack_dependency_report_error`, while the registration stands and the
        credential is still issued.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        manifest_json: str | None = None
        raw_manifest = msg.get("manifest")
        if raw_manifest is not None:
            try:
                manifest = parse_manifest(raw_manifest)
            except ManifestValidationError as exc:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": exc.code,
                        "message": str(exc),
                        "field": exc.field,
                    },
                )
                return
            if manifest.addon != identity:
                await _send(
                    ws,
                    {
                        "type": "error",
                        "code": INVALID_MANIFEST,
                        "message": (
                            f"manifest declares addon {manifest.addon!r} but is being "
                            f"registered for identity {identity!r}"
                        ),
                        "field": "addon",
                    },
                )
                return
            manifest_json = json.dumps(manifest.as_wire())
        else:
            # No manifest submitted -- an administrative re-registration (the
            # documented credential-rotation path) preserves whatever manifest
            # is already stored (`register_addon_identity`'s COALESCE), so the
            # signature verified here must be computed against that *same*
            # preserved manifest rather than treated as unsigned
            # (REQ-SECURITY-005 bug-002). Otherwise the stored manifest and the
            # row's publisher columns disagree, and re-registering silently
            # downgrades a verified add-on to unsigned -- refused outright
            # under `require_signatures`.
            existing_row = await asyncio.to_thread(self._store.get_addon_identity, identity)
            stored_manifest_json = existing_row.manifest if existing_row is not None else None
            if stored_manifest_json is not None:
                raw_manifest = json.loads(stored_manifest_json)
                try:
                    manifest = parse_manifest(raw_manifest)
                except ManifestValidationError as exc:
                    await _send(
                        ws,
                        {
                            "type": "error",
                            "code": exc.code,
                            "message": (
                                f"stored manifest for {identity!r} is no longer valid: {exc}"
                            ),
                            "field": exc.field,
                        },
                    )
                    return
            else:
                manifest = None

        # Read fresh on every registration -- never cached -- so an operator's
        # trust-file edit (adding, removing, or re-keying a publisher) applies
        # to the very next registration with no server restart.
        try:
            trust_policy = load_trust_policy(self._artalized_root / ".artalized")
        except TrustPolicyError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "trust_policy_invalid",
                    "message": str(exc),
                    "field": "publisher_signature",
                },
            )
            return

        signature = manifest.publisher_signature if manifest is not None else None
        try:
            verification = verify(
                "addon",
                identity,
                signature,
                lambda: addon_statement(signature.publisher, identity, raw_manifest),
                trust_policy,
            )
        except PublisherVerificationError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": exc.reason_code,
                    "message": exc.message,
                    "field": "publisher_signature",
                },
            )
            return

        label = msg.get("label")
        if not isinstance(label, str) or not label:
            label = identity
        register = functools.partial(
            self._store.register_addon_identity,
            identity,
            label,
            manifest_json,
            publisher_id=verification.publisher_id,
            publisher_name=verification.publisher_name,
        )
        async with self._addon_registry_changes:
            row = await self._admit_addon(identity, register)
            if row is not None:
                credential = await asyncio.to_thread(self._store.issue_addon_credential, identity)
        if row is None:
            await _send(ws, _addon_sessions_not_removed_error(identity))
            return
        # The credential plaintext exists nowhere but this reply, and issuing it
        # already rotated the previous one. A report failure must therefore never
        # abort the handler before the reply is sent: the registration stands and
        # the failure is named on the reply instead.
        report, report_error = await self._pack_dependency_report_outcome(
            identity, _stored_pack_dependencies(row)
        )
        await _send(
            ws,
            {
                "type": "addon_registered",
                "identity": row.identity,
                "label": row.label,
                "added_at": row.added_at,
                "manifest": json.loads(row.manifest) if row.manifest else None,
                "publisher": _publisher_wire(row),
                "pack_dependency_report": report,
                # A null report is the published way of saying the manifest declared
                # no `pack_dependencies`, so a failed check cannot borrow it: this
                # field names the failure and is null whenever the check succeeded.
                "pack_dependency_report_error": report_error,
                "credential": credential,
                # Carried on the same reply as the credential so the pairing
                # artifact an operator hands the add-on states the contract version
                # of the very server that issued it -- a second lookup could pair a
                # credential from one deployment with a version from another.
                "public_api_version": PUBLIC_API_VERSION,
                "public_api_major": PUBLIC_API_MAJOR,
            },
        )

    async def _admit_addon(
        self, identity: str, register: Callable[[], AddonIdentityRow]
    ) -> AddonIdentityRow | None:
        """Store a registration, for a withdrawn identity only once its sessions are gone.

        Returns ``None`` when they could not be removed; then nothing is stored.
        """
        existing = await asyncio.to_thread(self._store.get_addon_identity, identity)
        if addon_namespace_state(existing) is not AddonNamespaceState.WITHDRAWN:
            return await asyncio.to_thread(register)
        async with self._session_writes:
            if not await self._remove_addon_sessions(identity):
                return None
            return await asyncio.to_thread(register)

    async def _handle_addon_unregister(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        async with self._addon_registry_changes:
            withdrawn = await asyncio.to_thread(self._store.unregister_addon_identity, identity)
            if withdrawn:
                # First, because the removal can wait for the database.
                connections = self._unbind_addon_connections(identity)
                async with self._session_writes:
                    # The withdrawal is stored. `_bind_principal` refuses a session left
                    # behind until a release or registration has removed it.
                    await self._remove_addon_sessions(identity)
        if not withdrawn:
            await _send(ws, _addon_not_registered_error(identity))
            return
        await asyncio.gather(
            *(connection.close() for connection in connections - {ws}),
            return_exceptions=True,
        )
        await _send(ws, {"type": "addon_unregistered", "identity": identity})
        if ws in connections:
            # Last, so that the requester still gets the reply.
            await ws.close()

    async def _handle_addon_release(self, ws: ServerConnection, msg: dict) -> None:
        """Return a withdrawn identity to ordinary first-party use.

        Deliberately a second, explicit operator action rather than part of
        withdrawal. Withdrawal must only ever reduce an add-on's reach, so it
        leaves the identity unable to connect at all; releasing it -- which does
        hand the identity a first-party session on its next connect -- is the
        one place that decision is made, and it is refused for an identity that
        is still an active add-on.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        async with self._addon_registry_changes:
            reply = await self._release_addon(identity)
        await _send(ws, reply)

    async def _release_addon(self, identity: str) -> dict:
        """Release *identity* when it is withdrawn and its sessions are gone; return the reply."""
        row = await asyncio.to_thread(self._store.get_addon_identity, identity)
        state = addon_namespace_state(row)
        if state is AddonNamespaceState.ABSENT:
            return _addon_not_registered_error(identity)
        if state is AddonNamespaceState.ACTIVE:
            return {
                "type": "error",
                "code": "addon_not_withdrawn",
                "message": (
                    f"{identity} is still an active add-on; withdraw it with "
                    "addon_unregister before releasing it to first-party use"
                ),
                "field": "identity",
            }
        async with self._session_writes:
            if not await self._remove_addon_sessions(identity):
                return _addon_sessions_not_removed_error(identity)
            await asyncio.to_thread(self._store.release_addon_identity, identity)
        return {"type": "addon_released", "identity": identity}

    async def _handle_list_addons(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        rows = await asyncio.to_thread(self._store.list_addon_identities)
        await _send(
            ws,
            {
                "type": "addons",
                "addons": [
                    {
                        "identity": row.identity,
                        "label": row.label,
                        "added_at": row.added_at,
                        "withdrawn_at": row.withdrawn_at,
                        "manifest": json.loads(row.manifest) if row.manifest else None,
                        "publisher": _publisher_wire(row),
                    }
                    for row in rows
                ],
            },
        )

    async def _handle_addon_credential_revoke(self, ws: ServerConnection, msg: dict) -> None:
        """Revoke an add-on's credential independently of its registration.

        The registration, manifest and grants all survive: only the ability to
        authenticate dies. Revocation takes effect on the add-on's very next
        request -- the credential row is deleted, every session the credential
        established is revoked so no ``resume`` can reclaim one, and the
        identity's live connections are terminated. Re-registering the add-on
        issues a fresh credential.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        row = await asyncio.to_thread(self._store.get_addon_identity, identity)
        if addon_namespace_state(row) is AddonNamespaceState.ABSENT:
            await _send(ws, _addon_not_registered_error(identity))
            return
        revoked = await asyncio.to_thread(self._store.revoke_addon_credential, identity)
        async with self._session_writes:
            await asyncio.to_thread(
                self._session_store.revoke_for_subject, _addon_subject(identity)
            )
        await self._terminate_addon_credential_sessions(identity)
        await _send(
            ws,
            {
                "type": "addon_credential_revoked",
                "identity": identity,
                "revoked": revoked,
            },
        )

    async def _terminate_addon_credential_sessions(self, identity: str) -> None:
        """End live connections the identity's credential authenticated.

        Deliberately narrower than ``_unbind_addon_connections``: a session the
        identity established through a verified identity-provider token did not
        depend on the credential and survives its revocation -- the registration
        is intact and withdrawal, not credential revocation, is the operation
        that cuts the identity off entirely.
        """
        connections = {
            ws
            for ws in self._sockets_bound_to_addon(identity)
            if (session := self._authenticated.get(ws)) is not None
            and session.user_sub == _addon_subject(identity)
        }
        if not connections:
            return
        for connection in connections:
            self._remove_subscriptions(connection)
            self._authenticated.pop(connection, None)
            self._addon_connections.pop(connection, None)
        await asyncio.gather(
            *(connection.close() for connection in connections),
            return_exceptions=True,
        )

    async def _handle_addon_grant_add(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        capability = _parse_addon_capability(msg.get("capability"))
        if capability is None:
            await _send(ws, _invalid_capability_error(msg.get("capability")))
            return
        scope = msg.get("scope")
        if not isinstance(scope, str) or not scope:
            await _send(ws, _missing_scope_error())
            return
        pack, invalid_pack = _parse_optional_pack(msg.get("pack"))
        if invalid_pack is not None:
            await _send(ws, invalid_pack)
            return
        # Granting to an identity that is not an *active* add-on would create
        # authorization state for a principal that cannot connect, and would
        # silently pre-arm an identity an owner might register later for an
        # unrelated reason. A withdrawn identity is refused for the same reason:
        # re-admission must go through addon_register, which grants nothing.
        row = await asyncio.to_thread(self._store.get_addon_identity, identity)
        if addon_namespace_state(row) is not AddonNamespaceState.ACTIVE:
            await _send(ws, _addon_not_registered_error(identity))
            return
        row = await asyncio.to_thread(
            self._store.grant_addon_capability, identity, capability, scope, pack
        )
        await _send(
            ws,
            {
                "type": "addon_grant_added",
                "identity": row.identity,
                "capability": row.capability,
                "scope": row.scope,
                "pack": row.pack or None,
                "granted_at": row.granted_at,
            },
        )

    async def _handle_addon_grant_revoke(self, ws: ServerConnection, msg: dict) -> None:
        """Revoke one grant, or every grant the identity holds.

        Omitting ``capability`` and ``scope`` revokes everything -- the kill
        switch. The identity stays registered and may still connect; it simply
        can do nothing until it is granted something again.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        capability_raw = msg.get("capability")
        scope = msg.get("scope")
        if capability_raw is None and scope is None:
            revoked = await asyncio.to_thread(self._store.revoke_all_addon_capabilities, identity)
            await self._drop_unreadable_addon_subscriptions(identity)
            await _send(
                ws,
                {
                    "type": "addon_grant_revoked",
                    "identity": identity,
                    "capability": None,
                    "scope": None,
                    "revoked": revoked,
                },
            )
            return
        capability = _parse_addon_capability(capability_raw)
        if capability is None:
            await _send(ws, _invalid_capability_error(capability_raw))
            return
        if not isinstance(scope, str) or not scope:
            await _send(ws, _missing_scope_error())
            return
        pack, invalid_pack = _parse_optional_pack(msg.get("pack"))
        if invalid_pack is not None:
            await _send(ws, invalid_pack)
            return
        removed = await asyncio.to_thread(
            self._store.revoke_addon_capability, identity, capability, scope, pack
        )
        if not removed:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "grant_not_found",
                    "message": (
                        f"{identity} holds no {capability.value!r} grant on {scope!r}"
                        + (f" qualified to pack {pack!r}" if pack else "")
                    ),
                    "field": "capability",
                },
            )
            return
        await self._drop_unreadable_addon_subscriptions(identity)
        await _send(
            ws,
            {
                "type": "addon_grant_revoked",
                "identity": identity,
                "capability": capability.value,
                "scope": scope,
                "pack": pack or None,
                "revoked": 1,
            },
        )

    async def _handle_list_addon_grants(self, ws: ServerConnection, msg: dict) -> None:
        """Report the identity's grants next to what its manifest declared.

        The declared-versus-granted diff is computed here, where the operator
        reads it: ``declared_not_granted`` is what the add-on asked for and has
        not been given, ``granted_not_declared`` is what it holds beyond its own
        request. Neither list feeds any authorization decision.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        rows = await asyncio.to_thread(self._store.list_addon_grants, identity)
        identity_row = await asyncio.to_thread(self._store.get_addon_identity, identity)
        declared = _declared_capabilities(identity_row)
        granted = [
            {"capability": row.capability, "scope": row.scope, "pack": row.pack or None}
            for row in rows
        ]
        # The comparison key normalizes an absent pack to NO_PACK on both sides:
        # a declared entry that omitted `pack` and a granted row with no
        # qualifier are the same request, and only an equal-and-present pack on
        # both sides makes a pack-qualified declaration match a pack-qualified
        # grant (REQ-SERVER-033 AC-004).
        declared_set = {
            (entry["capability"], entry["scope"], entry.get("pack") or NO_PACK)
            for entry in declared or ()
        }
        granted_set = {
            (entry["capability"], entry["scope"], entry["pack"] or NO_PACK) for entry in granted
        }
        await _send(
            ws,
            {
                "type": "addon_grants",
                "identity": identity,
                "grants": [
                    {
                        "capability": row.capability,
                        "scope": row.scope,
                        "pack": row.pack or None,
                        "granted_at": row.granted_at,
                    }
                    for row in rows
                ],
                "declared": declared,
                "declared_not_granted": _sorted_triples(declared_set - granted_set),
                "granted_not_declared": _sorted_triples(granted_set - declared_set),
            },
        )

    async def _handle_pack_grant_add(self, ws: ServerConnection, msg: dict) -> None:
        """Grant a sandbox capability to a pack (REQ-SECURITY-004).

        A different grant subject than ``addon_grant_add``: the principal is a
        pack, not a connected add-on identity, so there is no ``identity`` or
        ``scope`` field. ``pack`` may be omitted for an unqualified grant,
        which covers any target pack including a workspace-local (no-pack)
        pipeline -- the same semantics ``_parse_optional_pack`` already
        documents for the add-on grant handlers.
        """
        if await self._require_owner(ws) is None:
            return
        capability = _parse_pack_capability(msg.get("capability"))
        if capability is None:
            await _send(ws, _invalid_pack_capability_error(msg.get("capability")))
            return
        pack, invalid_pack = _parse_optional_pack(msg.get("pack"))
        if invalid_pack is not None:
            await _send(ws, invalid_pack)
            return
        if capability in _EXACT_PACK_CAPABILITIES and pack == NO_PACK:
            await _send(ws, _pack_required_error(capability))
            return
        row = await asyncio.to_thread(self._store.grant_pack_capability, pack, capability)
        await _send(
            ws,
            {
                "type": "pack_grant_added",
                "pack": row.pack or None,
                "capability": row.capability,
                "granted_at": row.granted_at,
            },
        )

    async def _handle_pack_grant_revoke(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        capability = _parse_pack_capability(msg.get("capability"))
        if capability is None:
            await _send(ws, _invalid_pack_capability_error(msg.get("capability")))
            return
        pack, invalid_pack = _parse_optional_pack(msg.get("pack"))
        if invalid_pack is not None:
            await _send(ws, invalid_pack)
            return
        removed = await asyncio.to_thread(self._store.revoke_pack_capability, pack, capability)
        if not removed:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "grant_not_found",
                    "message": (f"pack {pack or NO_PACK!r} holds no {capability.value!r} grant"),
                    "field": "capability",
                },
            )
            return
        await _send(
            ws,
            {
                "type": "pack_grant_revoked",
                "pack": pack or None,
                "capability": capability.value,
                "revoked": 1,
            },
        )

    async def _handle_list_pack_grants(self, ws: ServerConnection, msg: dict) -> None:
        """List sandbox capability grants, optionally filtered to one pack.

        Omitting ``pack`` lists every pack-capability grant on the server --
        the audit surface for "who currently holds what."
        """
        if await self._require_owner(ws) is None:
            return
        pack_field = msg.get("pack")
        if pack_field is not None and (not isinstance(pack_field, str) or not pack_field):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_pack_value",
                    "message": "pack must be a non-empty string when present",
                    "field": "pack",
                },
            )
            return
        rows = await asyncio.to_thread(self._store.list_pack_capability_grants, pack_field)
        await _send(
            ws,
            {
                "type": "pack_grants",
                "pack": pack_field,
                "grants": [
                    {
                        "pack": row.pack or None,
                        "capability": row.capability,
                        "granted_at": row.granted_at,
                    }
                    for row in rows
                ],
            },
        )

    async def _handle_list_addon_pack_dependencies(self, ws: ServerConnection, msg: dict) -> None:
        """Re-run the pack-dependency check for an already-registered add-on.

        Scope and installed packs both change long after registration, so the
        answer registration gave is a snapshot; this verb is the same question
        asked again against current state. It re-registers nothing and touches
        no credential -- an operator can run it as often as they like.
        """
        if await self._require_owner(ws) is None:
            return
        identity = msg.get("identity")
        invalid = _validate_addon_identity(identity)
        if invalid is not None:
            await _send(ws, invalid)
            return
        row = await asyncio.to_thread(self._store.get_addon_identity, identity)
        if addon_namespace_state(row) is AddonNamespaceState.ABSENT:
            await _send(ws, _addon_not_registered_error(identity))
            return
        report, report_error = await self._pack_dependency_report_outcome(
            identity, _stored_pack_dependencies(row)
        )
        # Unlike registration there is no once-only credential to protect here,
        # so a failure is told rather than degraded: the operator asked for the
        # check and is owed the answer that it could not be run.
        if report_error is not None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": PACK_DEPENDENCY_REPORT_FAILED,
                    "message": (
                        f"the pack-dependency check for add-on {identity!r} could not "
                        f"be completed: {report_error}"
                    ),
                },
            )
            return
        await _send(
            ws,
            {
                "type": "addon_pack_dependencies",
                "identity": identity,
                "pack_dependency_report": report,
            },
        )

    async def _pack_dependency_report_outcome(
        self, identity: str, dependencies: tuple[PackDependency, ...] | None
    ) -> tuple[dict | None, str | None]:
        """Build the report for *identity*, or name the reason it is unavailable.

        Returns the report next to ``None``, or ``None`` next to a failure
        description -- never a report-shaped answer for a check that did not
        run. Both verbs ask the identical question, so both must survive the
        identical failures: resolution reads the state store and every scoped
        workspace's packs, and neither a locked database nor a pack executor
        shut down mid-drain may escape into the connection's read loop, which
        guards nothing and would tear the socket down without a reply. The guard
        lives here rather than at either call site so the two verbs cannot drift
        apart on failure again.
        """
        try:
            report = await self._pack_dependency_report(identity, dependencies)
        except Exception as exc:
            _logger.exception("pack-dependency report failed for add-on %s", identity)
            return None, f"{type(exc).__name__}: {exc}"
        return report, None

    async def _pack_dependency_report(
        self, identity: str, dependencies: tuple[PackDependency, ...] | None
    ) -> dict | None:
        """Resolve *dependencies* against the workspaces *identity* is scoped to.

        The grants are read for their scopes alone -- which workspaces to look
        in -- and never as an authorization input. Resolution reads each
        workspace's deployed packs, so it runs on the pack executor like every
        other pack-directed filesystem call.
        """
        if dependencies is None:
            return None
        grants = await self._addon_grants_for(identity)
        scopes = [grant.scope for grant in grants]
        projects = await asyncio.to_thread(self._project_registry.list)
        return await self._run_pack_blocking(
            partial(build_pack_dependency_report, dependencies, scopes, projects)
        )

    async def _handle_workspace_multi_user_write_set(self, ws: ServerConnection, msg: dict) -> None:
        if await self._require_owner(ws) is None:
            return
        enabled = msg.get("enabled")
        if not isinstance(enabled, bool):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing or invalid required field: enabled (boolean)",
                    "field": "enabled",
                },
            )
            return
        # The toggle persists regardless of the active mode. In oauth-personal
        # mode it is unenforced (multi-user write is hardcoded off), so a warning
        # is surfaced while the value is still stored.
        await asyncio.to_thread(self._store.set_multi_user_write, enabled)
        warning = None
        if self._auth_mode == AuthMode.OAUTH_PERSONAL:
            warning = (
                "multi-user write is unenforced in oauth-personal mode; the toggle "
                "is persisted but overridden by the active auth mode"
            )
        await _send(
            ws,
            {
                "type": "workspace_multi_user_write_set_ok",
                "enabled": enabled,
                "active_mode": self._auth_mode.value,
                "warning": warning,
            },
        )

    async def _handle_workspace_multi_user_write_status(
        self, ws: ServerConnection, msg: dict
    ) -> None:
        enabled = await asyncio.to_thread(self._store.get_multi_user_write)
        effective = enabled and self._auth_mode == AuthMode.API_KEY
        await _send(
            ws,
            {
                "type": "workspace_multi_user_write",
                "enabled": enabled,
                "active_mode": self._auth_mode.value,
                "effective": effective,
            },
        )

    # ------------------------------------------------------------------
    # Read-only server configuration & audit inspection (config/audit)
    # ------------------------------------------------------------------

    async def _handle_config_show(self, ws: ServerConnection, msg: dict) -> None:
        """Report the active server configuration (read-only).

        Surfaces the active auth mode, the bind address, the registration policy,
        the no-auth flag, and one allowlist-count line per project (OQ-002:
        per-project counts, not a workspace-wide total). Never mutates state.
        """
        if await self._require_owner(ws) is None:
            return
        projects = await asyncio.to_thread(self._store.list_projects)
        allowlist_counts: list[dict] = []
        for project in projects:
            entries = await asyncio.to_thread(self._store.list_allowlist_entries, project.id)
            allowlist_counts.append(
                {
                    "project_id": project.id,
                    "name": project.name,
                    "count": len(entries),
                }
            )
        await _send(
            ws,
            {
                "type": "config",
                "auth_mode": self._auth_mode.value,
                "bind_address": f"{self._bind_host}:{self._bind_port}",
                "registration_policy": self._registration_policy.value,
                "no_auth": self._no_auth,
                "allowlist_counts": allowlist_counts,
            },
        )

    async def _handle_audit_list(self, ws: ServerConnection, msg: dict) -> None:
        """List audit events, optionally filtered by ``since`` and ``event_type``.

        Point-in-time query (OQ-001): ``since`` is a lower time bound for backfill,
        not a live tail. ``event_type`` filters on the exact event kind. A
        malformed ``since`` is rejected with a structured error so the admin sees
        the problem rather than silently unfiltered output. Read-only.

        The response caps at the most-recent ``limit`` events but carries
        ``total`` (full match count), ``limit`` (the applied cap), and
        ``truncated`` so the caller can tell when older matches were dropped
        rather than mistake the capped view for the complete set (arch-003).
        """
        if await self._require_owner(ws) is None:
            return
        since = msg.get("since")
        if since is not None and not isinstance(since, str):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": "'since' must be an ISO-8601 timestamp string",
                    "field": "since",
                },
            )
            return
        if isinstance(since, str) and canonicalize_timestamp_text(since) is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_timestamp",
                    "message": f"'since' is not a valid ISO-8601 timestamp: {since!r}",
                    "field": "since",
                },
            )
            return
        event_type = msg.get("event_type")
        if event_type is not None and not isinstance(event_type, str):
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": "'event_type' must be a string",
                    "field": "event_type",
                },
            )
            return
        page = await asyncio.to_thread(self._store.list_audit_events_page, event_type, since)
        await _send(
            ws,
            {
                "type": "audit_entries",
                "entries": [_audit_event_to_wire(event) for event in page.events],
                "total": page.total,
                "limit": page.limit,
                "truncated": page.truncated,
            },
        )

    async def _handle_audit_show(self, ws: ServerConnection, msg: dict) -> None:
        """Return the full payload of a single audit event by id (read-only)."""
        if await self._require_owner(ws) is None:
            return
        event_id = msg.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: event_id",
                    "field": "event_id",
                },
            )
            return
        event = await asyncio.to_thread(self._store.get_audit_event, event_id)
        if event is None:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Audit event not found: {event_id!r}",
                },
            )
            return
        await _send(
            ws,
            {
                "type": "audit_event",
                "event": _audit_event_to_wire(event),
            },
        )

    # ------------------------------------------------------------------
    # Run-scoped chat API (chat.* namespace)
    # ------------------------------------------------------------------

    async def _handle_chat_list_threads(self, ws: ServerConnection, msg: dict) -> None:
        session = self._authenticated[ws]
        run_id = msg.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return

        exists = await asyncio.to_thread(self._run_monitor.run_exists, run_id)
        if not exists:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        threads = await asyncio.to_thread(self._store.list_chat_threads, run_id, session.user_sub)
        # Enrich node threads with the DAG node id (short id) the UI carries so a
        # thread opened from the drawer resolves via `hitl.history` (bug-012).
        # The store owns the chat/hitl tables only; the node_run -> node id
        # mapping lives in `node_runs` (run_monitor). Prefer `short_id` (the
        # author-facing alias the runs.dag snapshot keys on) and fall back to the
        # engine storage key for legacy rows — mirrors `_resolve_node_run_id`
        # and the `hitl.pending` broadcast (core._on_hitl_items).
        node_states = await asyncio.to_thread(self._run_monitor.list_run_node_run_states, run_id)
        short_id_by_node_run = {
            entry["id"]: (entry.get("short_id") or entry["node_id"]) for entry in node_states
        }
        for thread in threads:
            if thread.get("kind") == "node":
                thread["node_id"] = short_id_by_node_run.get(thread.get("node_run_id"))
        await _send(ws, {"type": "chat.threads", "run_id": run_id, "threads": threads})

    async def _handle_chat_get_thread(self, ws: ServerConnection, msg: dict) -> None:
        run_id = msg.get("run_id")
        thread_key = msg.get("thread_key")
        cursor = msg.get("cursor", 0)
        page_size = msg.get("page_size", 50)

        if not isinstance(run_id, str) or not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not isinstance(thread_key, str) or not thread_key:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: thread_key",
                    "field": "thread_key",
                },
            )
            return
        if not isinstance(cursor, int) or cursor < 0:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": "cursor must be a non-negative integer",
                    "field": "cursor",
                },
            )
            return
        if not isinstance(page_size, int) or page_size < 1:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "invalid_field",
                    "message": "page_size must be a positive integer",
                    "field": "page_size",
                },
            )
            return

        exists = await asyncio.to_thread(self._run_monitor.run_exists, run_id)
        if not exists:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        thread_found = await asyncio.to_thread(self._store.thread_exists, run_id, thread_key)
        if not thread_found:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Thread not found: {thread_key!r}",
                },
            )
            return

        messages = await asyncio.to_thread(
            self._store.get_thread_messages, run_id, thread_key, cursor, page_size
        )
        names = await asyncio.to_thread(
            self._session_store.emails_by_subject,
            [m.author_user_id for m in messages if m.author_user_id is not None],
        )
        await _send(
            ws,
            {
                "type": "chat.thread",
                "run_id": run_id,
                "thread_key": thread_key,
                "messages": [
                    {
                        "id": m.id,
                        "author_user_id": m.author_user_id,
                        "display_name": names.get(m.author_user_id),
                        "body": m.body,
                        "created_at": m.created_at,
                    }
                    for m in messages
                ],
                "has_more": len(messages) == page_size,
            },
        )

    async def _handle_chat_post_message(self, ws: ServerConnection, msg: dict) -> None:
        session = self._authenticated[ws]
        run_id = msg.get("run_id")
        body = msg.get("body")

        if not isinstance(run_id, str) or not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not isinstance(body, str) or not body:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: body",
                    "field": "body",
                },
            )
            return

        exists = await asyncio.to_thread(self._run_monitor.run_exists, run_id)
        if not exists:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        chat_msg: ChatMessage = await asyncio.to_thread(
            self._store.post_chat_message, run_id, session.user_sub, body
        )
        await _send(
            ws,
            {
                "type": "chat.message_posted",
                "run_id": run_id,
                "id": chat_msg.id,
                "created_at": chat_msg.created_at,
            },
        )

        subscribers = self._run_subs.get(run_id, set())
        if subscribers:
            await self._push_to_subscribers(
                subscribers,
                {
                    "type": "chat_message_posted",
                    "run_id": run_id,
                    "thread": {
                        "kind": "global",
                        "node_run_id": None,
                        "label": "Run Notes",
                    },
                    "message": {
                        "id": chat_msg.id,
                        "author_user_id": session.user_sub,
                        "created_at": chat_msg.created_at,
                    },
                },
            )

    async def _handle_chat_mark_read(self, ws: ServerConnection, msg: dict) -> None:
        session = self._authenticated[ws]
        run_id = msg.get("run_id")
        thread_key = msg.get("thread_key")
        last_seen_message_id = msg.get("last_seen_message_id")

        if not isinstance(run_id, str) or not run_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: run_id",
                    "field": "run_id",
                },
            )
            return
        if not isinstance(thread_key, str) or not thread_key:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "Missing required field: thread_key",
                    "field": "thread_key",
                },
            )
            return
        if not isinstance(last_seen_message_id, int) or last_seen_message_id < 0:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "missing_field",
                    "message": "last_seen_message_id must be a non-negative integer",
                    "field": "last_seen_message_id",
                },
            )
            return

        exists = await asyncio.to_thread(self._run_monitor.run_exists, run_id)
        if not exists:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Run not found: {run_id!r}",
                },
            )
            return

        thread_found = await asyncio.to_thread(self._store.thread_exists, run_id, thread_key)
        if not thread_found:
            await _send(
                ws,
                {
                    "type": "error",
                    "code": "not_found",
                    "message": f"Thread not found: {thread_key!r}",
                },
            )
            return

        await asyncio.to_thread(
            self._store.upsert_chat_read,
            session.user_sub,
            run_id,
            thread_key,
            last_seen_message_id,
        )
        await _send(
            ws,
            {
                "type": "chat.read_marked",
                "run_id": run_id,
                "thread_key": thread_key,
                "last_seen_message_id": last_seen_message_id,
            },
        )

    # ------------------------------------------------------------------
    # REQ-PLATFORM-018: Pipeline test-case discovery
    # ------------------------------------------------------------------

    async def _handle_pipeline_test_list(self, ws: ServerConnection, msg: dict) -> None:
        """Return the list of test-case YAML filenames for a registered pipeline.

        Test cases live at ``<workspace>/<pipeline_dir>/<pipeline_name>/tests/``
        co-located with the pipeline YAML (AC-001, AC-006).
        """
        pipeline_id = msg.get("pipeline_id")
        if not pipeline_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: pipeline_id",
                },
            )
            return
        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Pipeline not found: {pipeline_id}",
                },
            )
            return

        workspace_root = Path(record.workspace_path)
        tests_dir = _pipeline_tests_dir(workspace_root, record.pipeline_config)

        try:
            entries = await asyncio.to_thread(_list_test_cases, tests_dir)
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to list test cases: {exc}",
                },
            )
            return

        await _send(
            ws,
            {
                "type": "pipeline.test.list",
                "pipeline_id": pipeline_id,
                "test_cases": entries,
            },
        )

    async def _handle_pipeline_test_read(self, ws: ServerConnection, msg: dict) -> None:
        """Return the parsed contents of a single test-case YAML file (AC-006)."""
        pipeline_id = msg.get("pipeline_id")
        case_name = msg.get("case_name")
        if not pipeline_id:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: pipeline_id",
                },
            )
            return
        if not isinstance(case_name, str) or not case_name:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": "Missing required field: case_name",
                },
            )
            return

        try:
            record = self._registry.get(pipeline_id)
        except PipelineNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Pipeline not found: {pipeline_id}",
                },
            )
            return

        workspace_root = Path(record.workspace_path)
        tests_dir = _pipeline_tests_dir(workspace_root, record.pipeline_config)
        # Prevent path traversal: case_name must be a plain filename with no
        # directory components and resolve within the tests directory.
        sanitised = Path(case_name).name
        if not sanitised or sanitised != case_name:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Invalid case_name: {case_name!r}",
                },
            )
            return
        yaml_filename = sanitised if sanitised.endswith(".yaml") else f"{sanitised}.yaml"
        case_path = tests_dir / yaml_filename
        try:
            resolved = await asyncio.to_thread(case_path.resolve)
            tests_resolved = await asyncio.to_thread(tests_dir.resolve)
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to resolve path: {exc}",
                },
            )
            return
        try:
            resolved.relative_to(tests_resolved)
        except ValueError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Invalid case_name: {case_name!r}",
                },
            )
            return

        try:
            content = await asyncio.to_thread(case_path.read_text, encoding="utf-8")
        except FileNotFoundError:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Test case not found: {case_name!r}",
                },
            )
            return
        except OSError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Failed to read test case: {exc}",
                },
            )
            return

        try:
            parsed = await asyncio.to_thread(yaml.safe_load, content)
        except yaml.YAMLError as exc:
            await _send(
                ws,
                {
                    "type": "error",
                    "message": f"Invalid YAML in test case {case_name!r}: {exc}",
                },
            )
            return

        await _send(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": pipeline_id,
                "case_name": case_name,
                "test_case": parsed,
            },
        )

    def _remove_subscriptions(self, ws: ServerConnection) -> None:
        # Every teardown path funnels here — socket close, `logout`, and add-on
        # withdrawal — so a subscription tier listed in this tuple is cleaned up
        # by all three at once.
        self._account_subs.discard(ws)
        for subs_dict in (
            self._project_subs,
            self._pipeline_subs,
            self._run_subs,
            self._pack_subs,
        ):
            empty_keys = []
            for key, subscriber_set in subs_dict.items():
                subscriber_set.discard(ws)
                if not subscriber_set:
                    empty_keys.append(key)
            for key in empty_keys:
                del subs_dict[key]
                self._known_pack_watch_fingerprints.pop(key, None)
                self._pack_watch_failures.pop(key, None)
        self._prune_known_states()

    def _prune_known_states(self) -> None:
        """Clear cached states when no subscribers remain for a scope tier.

        Each run-level change-detection cache is tracked per tier, so each is
        cleared independently the moment its own subscriber table empties.
        """
        if not self._project_subs:
            self._known_run_states_project.clear()
            self._known_run_audits_project.clear()
            self._known_lines_project.clear()
        if not self._pipeline_subs:
            self._known_run_states_pipeline.clear()
            self._known_run_audits_pipeline.clear()
        if not self._run_subs:
            self._known_run_states_run.clear()
            self._known_run_audits_run.clear()
            self._known_node_run_states.clear()
            self._known_output_chunk_seq.clear()
        if not self._pack_subs:
            self._known_pack_watch_fingerprints.clear()
            self._pack_watch_failures.clear()
        if not (self._project_subs or self._pipeline_subs or self._run_subs):
            # No subscriber remains to push to, so the resolved event scopes are
            # dead weight. Dropping them here bounds the caches by the same rule
            # the change-detection caches already follow.
            self._pipeline_scope_cache.clear()
            self._run_pipeline_cache.clear()
            self._node_run_pipeline_cache.clear()

    # ------------------------------------------------------------------
    # REQ-SERVER-002 AC-007: Background state change poller
    # ------------------------------------------------------------------

    async def _run_state_poll_loop(self) -> None:
        while True:
            await asyncio.sleep(_RUN_STATE_POLL_INTERVAL)
            await self._check_run_state_changes()
            await self._check_incident_creations()
            await self._check_incident_closures()

    async def _pack_capability_watch_loop(self) -> None:
        """Drive pack-capability change detection on a task of its own.

        Serving a subscription executes pack-provided code across the engine
        subprocess boundary, and a pack is untrusted by design: it may block for
        its entire budget. Sharing the run-state loop with it would suspend
        run-state, node-state, output-chunk and incident pushes for every
        connected client -- the first-party UI included -- for as long as one
        third-party handler cared to run. Capability work therefore gets its own
        task, and the platform's own streaming never waits on it.

        A cycle is started rather than awaited, for the same reason at the next
        level down: a capability whose invocation outlives the interval must not
        postpone the next cycle for every other subscription. Re-entering the
        same subscription is prevented by the in-flight guard the cycle keeps,
        not by the loop blocking on it.
        """
        while True:
            await asyncio.sleep(_PACK_WATCH_POLL_INTERVAL)
            cycle = asyncio.create_task(self._check_pack_capability_watches())
            self._pack_watch_cycles.add(cycle)
            cycle.add_done_callback(self._pack_watch_cycles.discard)

    async def _cancel_pack_watch_cycles(self) -> None:
        """Cancel any watch cycle still running, so shutdown leaves nothing behind."""
        cycles = list(self._pack_watch_cycles)
        for cycle in cycles:
            cycle.cancel()
        for cycle in cycles:
            try:
                await cycle
            except asyncio.CancelledError:
                pass
        self._pack_watch_cycles.clear()

    async def _check_incident_creations(self) -> None:
        """Broadcast `incident_created` for incident rows new since the last poll.

        The engine writes incident rows at the moment of terminal failure; a
        new ROW appears only for the first occurrence of a failure signature
        within a run (repeats update the existing row in place), so watching
        for new ids naturally emits the creation event exactly once per
        distinct failure. The first poll after startup baselines against the
        current maximum id without emitting, so pre-existing backlog is not
        re-announced. Delivery is a broadcast to all authenticated
        connections — subscriber-independent, mirroring `hitl.pending` — so
        an incident-feed consumer needs no run-scope subscription. An add-on
        connection is filtered further by its own grants, which is why the
        frame carries the incident's `run_id` at the top level.
        """
        if self._known_max_incident_id is None:
            self._known_max_incident_id = await asyncio.to_thread(self._run_monitor.max_incident_id)
            return
        new_incidents = await asyncio.to_thread(
            self._run_monitor.list_incidents_after, self._known_max_incident_id
        )
        if not new_incidents:
            return
        self._known_max_incident_id = max(i["id"] for i in new_incidents)
        for incident in new_incidents:
            await self.broadcast(
                {
                    "type": "incident_created",
                    # bug-001: the event carries its own workspace handle at the
                    # TOP level. `_resolve_event_scope` inspects only top-level
                    # handles, so a run id reachable solely inside `incident`
                    # leaves the event at `GLOBAL_SCOPE` -- and an add-on holding
                    # read on exactly the workspace whose run failed would be
                    # filtered out of its own workspace's escalation signal, with
                    # no error frame to show for it. `run_id` rather than
                    # `pipeline_id`: the incident row's stored pipeline id is
                    # always the producing engine config's id, never the server's
                    # registry id, so it never dereferences to a workspace. The
                    # run id is the only handle that can -- it resolves through
                    # the `runs` table and then through the registry. It does not
                    # always: a sub-pipeline incident carries the composite
                    # `<run id>/<invocation node>` scope and a headless run's id
                    # names no server-created run row, so both fall through to
                    # GLOBAL_SCOPE. That excluded set is the one
                    # `doc/server-websocket-api.md` enumerates.
                    "run_id": incident["run_id"],
                    "incident": _incident_to_wire(incident),
                }
            )

    async def _check_incident_closures(self) -> None:
        """Broadcast `incidents_closed` for incidents that stopped being open since the last poll.

        The engine closes an incident when its step succeeds in a later run, and a
        person or an add-on can resolve one, so the store is compared and no writer has
        to announce anything. One frame per pipeline: its top-level `pipeline_id` is the
        handle `_resolve_event_scope` filters an add-on's events by, and closing a whole
        backlog stays a handful of frames.
        """
        still_open = await asyncio.to_thread(self._run_monitor.open_incident_pipelines)
        previous, self._known_open_incidents = self._known_open_incidents, still_open
        closed: dict[str | None, list[int]] = {}
        for incident_id, pipeline_id in (previous or {}).items():
            if incident_id not in still_open:
                closed.setdefault(pipeline_id, []).append(incident_id)
        for pipeline_id, incident_ids in closed.items():
            await self.broadcast(
                {
                    "type": "incidents_closed",
                    "pipeline_id": pipeline_id,
                    "incident_ids": sorted(incident_ids),
                }
            )

    async def _push_audit_changes(
        self,
        subscribers: set,
        known: dict[str, dict],
        pipeline_by_run: dict[str, str],
        *,
        project_id: str | None = None,
    ) -> None:
        """Push `run_audit_changed` for each run whose audit status or progress moved.

        REQ-PIPELINE-107 AC-005/AC-006: the run monitor shows the recorded state of a
        run's per-run audit; no new one starts (REQ-PIPELINE-152). `known` is the subscriber tier's own change-detection
        cache, so each tier sees a change exactly once.
        """
        if not pipeline_by_run:
            return
        states = await asyncio.to_thread(
            self._run_monitor.list_run_audit_states, list(pipeline_by_run)
        )
        for run_id, state in states.items():
            if known.get(run_id) == state:
                continue
            known[run_id] = state
            frame = {
                "type": "run_audit_changed",
                "pipeline_id": pipeline_by_run[run_id],
                "run_id": run_id,
                "audit": state,
            }
            if project_id is not None:
                frame["project_id"] = project_id
            await self._push_to_subscribers(subscribers, frame)

    async def _check_run_state_changes(self) -> None:
        for project_id, subscribers in list(self._project_subs.items()):
            if not subscribers:
                continue
            current = await asyncio.to_thread(self._run_monitor.list_project_run_states, project_id)
            for entry in current:
                run_id = entry["id"]
                status = entry["status"]
                if self._known_run_states_project.get(run_id) != status:
                    self._known_run_states_project[run_id] = status
                    # REQ-UI-023 FB-009: include failure_reason so subscribers
                    # can surface a banner explaining a terminal failure
                    # without re-fetching the run row.
                    await self._push_to_subscribers(
                        subscribers,
                        {
                            "type": "run_state_changed",
                            "project_id": project_id,
                            "pipeline_id": entry["pipeline_id"],
                            "run_id": run_id,
                            "run_number": entry.get("run_number"),
                            "status": status,
                            "failure_reason": entry.get("failure_reason"),
                            "failure_kind": entry.get("failure_kind"),
                            "end_status": entry.get("end_status"),
                            "end_message": entry.get("end_message"),
                            "started_at": entry.get("started_at"),
                            "ended_at": entry.get("ended_at"),
                        },
                    )
            await self._push_audit_changes(
                subscribers,
                self._known_run_audits_project,
                {entry["id"]: entry["pipeline_id"] for entry in current},
                project_id=project_id,
            )
            await self._push_line_changes(project_id, subscribers)

        for pipeline_id, subscribers in list(self._pipeline_subs.items()):
            if not subscribers:
                continue
            current = await asyncio.to_thread(
                self._run_monitor.list_pipeline_run_states, pipeline_id
            )
            for entry in current:
                run_id = entry["id"]
                status = entry["status"]
                if self._known_run_states_pipeline.get(run_id) != status:
                    self._known_run_states_pipeline[run_id] = status
                    await self._push_to_subscribers(
                        subscribers,
                        {
                            "type": "run_state_changed",
                            "pipeline_id": pipeline_id,
                            "run_id": run_id,
                            "run_number": entry.get("run_number"),
                            "status": status,
                            "failure_reason": entry.get("failure_reason"),
                            "failure_kind": entry.get("failure_kind"),
                            "end_status": entry.get("end_status"),
                            "end_message": entry.get("end_message"),
                            "started_at": entry.get("started_at"),
                            "ended_at": entry.get("ended_at"),
                        },
                    )
            await self._push_audit_changes(
                subscribers,
                self._known_run_audits_pipeline,
                {entry["id"]: pipeline_id for entry in current},
            )

        for run_id, subscribers in list(self._run_subs.items()):
            if not subscribers:
                continue
            # Run-scope subscribers (e.g. the `artalized run` CLI blocking on a
            # terminal state) need run-level transitions too, not just node
            # events. The project/pipeline branches above only reach their own
            # subscriber tiers, and each tier tracks change detection against its
            # own per-tier cache, so a transition consumed by an earlier tier
            # loop in this same cycle does not starve the run-scope push.
            run_state = await asyncio.to_thread(self._run_monitor.get_run_state, run_id)
            if run_state is not None:
                status = run_state["status"]
                if self._known_run_states_run.get(run_id) != status:
                    self._known_run_states_run[run_id] = status
                    await self._push_to_subscribers(
                        subscribers,
                        {
                            "type": "run_state_changed",
                            "pipeline_id": run_state["pipeline_id"],
                            "run_id": run_id,
                            "run_number": run_state.get("run_number"),
                            "status": status,
                            "failure_reason": run_state["failure_reason"],
                            "failure_kind": run_state.get("failure_kind"),
                            "end_status": run_state.get("end_status"),
                            "end_message": run_state.get("end_message"),
                            "started_at": run_state.get("started_at"),
                            "ended_at": run_state.get("ended_at"),
                        },
                    )

            if run_state is not None:
                await self._push_audit_changes(
                    subscribers,
                    self._known_run_audits_run,
                    {run_id: run_state["pipeline_id"]},
                )

            current = await asyncio.to_thread(self._run_monitor.list_run_node_run_states, run_id)
            if not current:
                continue
            # Compute the node_id -> node_name lookup once per run per cycle so
            # subscribers receive a human-readable name on every transition
            # without each client re-fetching the DAG (REQ-UI-014 AC-005).
            name_map = await asyncio.to_thread(self._run_monitor.get_node_name_map_for_run, run_id)
            for entry in current:
                # REQ-PIPELINE-030 AC-010 (bug-014, bug-016): every row of the
                # run is broadcast, INCLUDING sub-scoped ones, each tagged with
                # its `variable_scope`. This frame is a run-scope broadcast with
                # several consumers that address the node run differently, so
                # the boundary is a tag each consumer applies, not a drop:
                #   - the monitor's DAG overlay maps `node_id` onto a DAG node
                #     (`withNodeState`) and MUST apply `belongs_to_run_scope`,
                #     or a colliding subpipeline node repaints the invoking
                #     pipeline's node (bug-014);
                #   - the thread view's status source, the running/overview
                #     "current node" rows and `artalized run`'s progress printer
                #     address the node run BY ID and legitimately need a
                #     subpipeline node's transitions — dropping here destroyed
                #     information no client could recover (bug-016).
                # Identical treatment to `node.output_chunk` below. The dedup
                # cache stays keyed by node_run_id, so each row transitions once.
                nr_id = entry["id"]
                node_id = entry["node_id"]
                # REQ-PIPELINE-029: node_id is the engine's storage key (UUID
                # when the YAML node declared a `uuid:` sibling). The short ID
                # is what authors typed and what name_map (built from the DAG
                # snapshot) is keyed by; prefer it for display.
                short_id = entry.get("short_id") or node_id
                status = entry["status"]
                # REQ-PIPELINE-076/082: fold usage/served-model AND the
                # ledger's own invocation count into the dedup signature, so
                # either a usage-only change on a still-`running` node (live
                # token accumulation) or a new ledger row being appended
                # (a retry attempt) still triggers a broadcast, not only a
                # status transition (AC-004's highest-risk detail).
                ledger_rows = entry.get("ledger_rows") or []
                usage_signature = (
                    entry.get("usage_input_tokens"),
                    entry.get("usage_output_tokens"),
                    entry.get("usage_cache_creation_tokens"),
                    entry.get("usage_cache_read_tokens"),
                    entry.get("usage_thinking_tokens"),
                    entry.get("reported_cost"),
                    entry.get("served_model"),
                    len(ledger_rows),
                    cache_lapse_from_ledger_rows(ledger_rows),
                )
                # REQ-UI-114: the recovery counter joins the signature so the
                # next Agent Watchdog attempt broadcasts even though the status
                # stays `recovering`.
                recovery = entry.get("recovery")
                recovery_signature = (
                    tuple(sorted(recovery.items())) if recovery is not None else None
                )
                signature = (status, usage_signature, recovery_signature)
                previous_signature = self._known_node_run_states.get(nr_id)
                if previous_signature != signature:
                    self._known_node_run_states[nr_id] = signature
                    # `failure_reason` and `elapsed_seconds` describe THIS
                    # node run's attempt (`nr_id`'s own row), so a client
                    # keying its clearing rule on `node_run_id` sees exactly
                    # the current attempt's values on the transition that
                    # announces it -- never a prior attempt's, since a new
                    # attempt gets a new `node_runs` row and therefore a new
                    # `nr_id`. `usage`/`served_model` are attempt-scoped the
                    # same way (REQ-PIPELINE-076).
                    frame = {
                        "type": "node_run_state_changed",
                        "run_id": run_id,
                        "node_run_id": nr_id,
                        "node_id": node_id,
                        "short_id": short_id,
                        "node_name": _display_node_name(
                            name_map, short_id, entry.get("variable_scope"), run_id
                        ),
                        "status": status,
                        **_batch_submitted_at_member(entry),
                        "variable_scope": entry.get("variable_scope"),
                        # REQ-BUG-021: the fan-out branch this row belongs to
                        # (`null` for a top-level node), so a client folds the
                        # transition into that node's per-item executions.
                        "item_key": entry.get("item_key"),
                        "failure_reason": entry.get("failure_reason"),
                        "elapsed_seconds": compute_elapsed_seconds(
                            entry.get("start_timestamp"), entry.get("end_timestamp")
                        ),
                        # REQ-EXTENSION-026 AC-001: this row's attempt
                        # number, same latest-row-per-attempt scoping as
                        # `failure_reason`/`elapsed_seconds` above.
                        "attempt": entry.get("attempt"),
                        # REQ-UI-114: the Agent Watchdog recovery counter
                        # (`null` when the node never entered recovery).
                        "recovery": recovery,
                        "usage": usage_object_from_node_run_state(entry, ledger_rows),
                        # REQ-PIPELINE-082 AC-004: per-attempt invocation count
                        # and breakdown, mirroring `runs.get`'s node-run shape.
                        "invocation_count": len(ledger_rows),
                        "invocations": [invocation_summary(r) for r in ledger_rows],
                        "served_model": entry.get("served_model"),
                    }
                    previous_status = (
                        previous_signature[0] if previous_signature is not None else None
                    )
                    if recovery_passed_unobserved(
                        entry, previous_status, window_seconds=_RECOVERY_REPLAY_WINDOW_SECONDS
                    ):
                        await self._push_to_subscribers(
                            subscribers, {**frame, "status": "recovering"}
                        )
                    await self._push_to_subscribers(subscribers, frame)

            # REQ-PIPELINE-058: broadcast newly-persisted agent output chunks
            # over the same `node.output_chunk` channel the UI already consumes.
            # Read all chunks for the run and forward only those above the
            # per-node-run high-water mark, so each chunk is broadcast once even
            # across multiple agent nodes (chunk `seq` is per-node-run).
            # Every row of the run, INCLUDING sub-scoped ones: output chunks are
            # keyed by node_run_id and a subpipeline node's stream legitimately
            # belongs to this run. The frame carries the row's `variable_scope`
            # so a consumer can tell the two sides apart (AC-010) rather than
            # the server dropping a stream a subpipeline-aware view needs.
            node_runs_by_id = {entry["id"]: entry for entry in current}
            await self._broadcast_new_output_chunks(run_id, subscribers, node_runs_by_id)

    async def _broadcast_new_output_chunks(
        self,
        run_id: str,
        subscribers: set[ServerConnection],
        node_runs_by_id: dict[str, dict],
    ) -> None:
        """Push not-yet-seen persisted output chunks to run-scope subscribers.

        Chunk `seq` is per-node-run, so the run-wide `list_output_chunks_for_run`
        result is filtered against a per-node-run high-water mark. The emitted
        message carries `run_id` and `node_run_id` so a chunk is tied to the
        exact executing attempt, `stream` to distinguish subprocess stdout from
        stderr, `node_id` (short id) plus `content` for the UI render, and
        `variable_scope` — the boundary discriminator (AC-010) a consumer keying
        a live buffer by node id needs so a colliding subpipeline node's stdout
        does not accumulate into the invoking pipeline's node (bug-015).
        """
        chunks = await asyncio.to_thread(self._run_monitor.list_output_chunks_for_run, run_id)
        for chunk in chunks:
            node_run_id = chunk["node_run_id"]
            seq = chunk["seq"]
            last_seq = self._known_output_chunk_seq.get(node_run_id, -1)
            if seq <= last_seq:
                continue
            self._known_output_chunk_seq[node_run_id] = seq
            node_run = node_runs_by_id.get(node_run_id) or {}
            node_id = node_run.get("short_id") or node_run.get("node_id") or node_run_id
            await self._push_to_subscribers(
                subscribers,
                {
                    "type": "node.output_chunk",
                    "run_id": run_id,
                    "node_id": node_id,
                    "node_run_id": node_run_id,
                    "seq": seq,
                    "stream": chunk["stream"],
                    "content": chunk["content"],
                    "variable_scope": node_run.get("variable_scope"),
                },
            )


def read_auto_start(yaml_path: Path) -> bool:
    """Return the pipeline's `auto_start` flag from the YAML file.

    Defaults to ``False`` when the file is missing, unreadable, fails to
    parse, or omits the field. Backward compatible by design (REQ-PIPELINE-015
    AC-004): pre-existing YAML without the field is treated as manual-start.
    """
    section = pipeline_section(yaml_path)
    if section is None:
        return False
    return bool(section.get("auto_start", False))


def read_pack(yaml_path: Path) -> str | None:
    """Return the pipeline's `pack` field from the YAML file.

    Defaults to ``None`` when the file is missing, unreadable, fails to parse,
    omits the field, or carries a non-string value. The namespaced value (e.g.
    ``artalized/demo``) is returned verbatim when present.
    """
    section = pipeline_section(yaml_path)
    if section is None:
        return None
    value = section.get("pack")
    if not isinstance(value, str) or not value:
        return None
    return value


def read_user_invocable(yaml_path: Path) -> bool:
    """Return the pipeline's `user_invocable` flag from the YAML file.

    Defaults to ``True`` when the file is missing, unreadable, fails to
    parse, omits the field, or carries a non-boolean value (REQ-PIPELINE-016
    AC-001 default semantics). The lazy reader mirrors :func:`read_auto_start`:
    schema validation is the engine's responsibility at config load time;
    this helper is purely the API-surface accessor.
    """
    section = pipeline_section(yaml_path)
    if section is None:
        return True
    value = section.get("user_invocable", True)
    if not isinstance(value, bool):
        return True
    return value


def _display_node_name(
    name_map: dict[str, str],
    short_id: str,
    variable_scope: str | None,
    run_id: str,
) -> str:
    """Resolve the `node_name` a `node_run_state_changed` frame carries.

    REQ-PIPELINE-030 AC-010 (bug-019). `name_map` comes from
    `get_node_name_map_for_run`, which reads the run's `dag_snapshots` row — the
    INVOKING pipeline's DAG, and only that. A subpipeline's node runs are
    recorded under the same run id but are not in that DAG, so looking a
    sub-scoped short id up there is a false hit whenever the id exists on both
    sides of the boundary: the frame ships the parent node's display label for a
    different node's transition, and every consumer that renders `node_name`
    (`artalized run`'s progress printer, the running/overview "current node" rows)
    reports the wrong node.

    The invoking pipeline's DAG cannot name a node it does not contain, so a
    sub-scoped row falls back to its bare short id — what the doc already
    promises when no `name:` is set. This is the same boundary predicate the
    frame's `variable_scope` tag carries, applied to the one field that must be
    resolved before the tag reaches the consumer.
    """
    if belongs_to_run_scope({"variable_scope": variable_scope}, run_id):
        return name_map.get(short_id, short_id)
    return short_id


def _attach_node_names(
    run: dict,
    name_map: dict[str, str],
    run_id: str,
) -> None:
    """Attach each node run's display label to the `runs.get` payload.

    REQ-CLI-017 AC-003 (bug-004). `node_run_state_changed` already carries a
    resolved `node_name`, which is why `artalized runs attach` prints human
    labels; the `runs.get` row shape has no such field, so `artalized runs
    status` fell back to the raw id and the two halves of the same verb
    described one run differently. Resolved here, through the same
    `_display_node_name` the event emitters use, so every `runs.get` consumer
    (CLI and UI alike) sees one label per node rather than each deriving its own.
    """
    for node_run in run.get("node_runs", []):
        short_id = node_run.get("short_id") or node_run.get("node_id", "")
        node_run["node_name"] = _display_node_name(
            name_map, short_id, node_run.get("variable_scope"), run_id
        )


def _pipeline_to_dict(
    record,
    *,
    user_invocable: bool = True,
    pack: str | None = None,
    declared_binding_profile: str = "default",
    provenance: str | None = None,
    launch_metadata: tuple[str | None, list[str]] | None = None,
    catalog_facts: CatalogFacts | None = None,
    declares_probe: bool = False,
    registration: dict,
) -> dict:
    payload = {
        "id": record.id,
        "name": Path(record.pipeline_config).stem,
        "workspace_path": record.workspace_path,
        "pipeline_config": record.pipeline_config,
        "status": record.status.value,
        "retry_count": record.retry_count,
        "last_error": record.last_error,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "user_invocable": user_invocable,
        "pack": pack,
        "quarantined": record.quarantined,
        "declared_binding_profile": declared_binding_profile,
        "provenance": provenance,
        "declares_state_probe": declares_probe,
        "registration": registration,
    }
    if launch_metadata is not None and catalog_facts is not None:
        description, keywords = launch_metadata
        payload["description"] = description
        payload["keywords"] = keywords
        payload["inputs"] = [
            {"name": item.name, "required": item.required} for item in catalog_facts.inputs
        ]
        payload["can_stop_at_gate"] = catalog_facts.can_stop_at_gate
    return payload


def _generated_pipeline_write_refusal(
    workspace_root: Path, pipeline_config: str, yaml_path: Path
) -> dict | None:
    """The `pipeline.write_error` refusing a write into a generated pack, or None.

    A generated pipeline's permanent home is the generator input: a write into the
    generated store, or to a pipeline of a generated pack, would be lost at the next
    generation, so it is refused naming the generating extension (REQ-PLATFORM-077).
    """
    split = split_pack_address(pipeline_config)
    pack_name = split[0] if split is not None else pack_of_pipeline_path(workspace_root, yaml_path)
    if pack_name is None:
        return None
    message = generated_pack_refusal(
        workspace_root, pack_name, f"write the pipeline '{pipeline_config}'"
    )
    if message is None:
        return None
    return {
        "type": "pipeline.write_error",
        "code": "pack_is_generated",
        "message": message,
        "field": "pipeline_config",
    }


def _pipeline_provenance(workspace_path: str, pipeline_config: str) -> str | None:
    """The layer a pack pipeline's pack resolves in (REQ-PACK-022), or None for a user-owned one."""
    split = split_pack_address(pipeline_config)
    if split is None:
        return None
    return pack_provenance(Path(workspace_path), split[0])


def _project_to_dict(project: Project, pipelines, home_workspace: str, is_owner: bool) -> dict:
    """Describe *project* to a caller; *is_owner* says whether that is the workspace owner."""
    is_home = project.workspace_path == home_workspace
    return {
        "id": project.id,
        "name": project.name,
        "workspace_path": project.workspace_path,
        "owner_id": project.owner_id,
        "ignore_mode": project.ignore_mode,
        "config_root": project.config_root,
        "created_at": project.created_at,
        "updated_at": project.updated_at,
        "status": derive_status(project, pipelines, home_workspace),
        "home": is_home,
        "can_modify": is_owner and not is_home,
    }


def _validate_add_project_payload(
    name, workspace_path, packs, ignore_mode=None, config_root=None, taken_roots=()
) -> dict | None:
    if not isinstance(name, str) or not name:
        return {
            "type": "error",
            "message": "Missing required field: name",
            "field": "name",
        }
    if not isinstance(workspace_path, str) or not workspace_path:
        return {
            "type": "error",
            "message": "Missing required field: workspace_path",
            "field": "workspace_path",
        }
    path = Path(workspace_path)
    if not path.is_absolute():
        return {
            "type": "error",
            "message": f"workspace_path must be absolute: {workspace_path!r}",
            "field": "workspace_path",
        }
    refusal_reason = refused_workspace_reason(workspace_path)
    if refusal_reason is not None:
        return {
            "type": "error",
            "code": "workspace_refused",
            "field": "workspace_path",
            "message": f"workspace_path {workspace_path!r} is refused: {refusal_reason}",
        }
    if not path.is_dir():
        return {
            "type": "error",
            "message": f"workspace_path does not exist: {workspace_path!r}",
            "field": "workspace_path",
        }
    if not isinstance(packs, list) or not all(isinstance(entry, str) and entry for entry in packs):
        return {
            "type": "error",
            "message": "packs must be a list of non-empty pack name strings",
            "field": "packs",
        }
    if parse_ignore_mode(ignore_mode) is None:
        return {
            "type": "error",
            "code": "invalid_ignore_mode",
            "field": "ignore_mode",
            "message": (
                f"Unknown ignore_mode {ignore_mode!r}; "
                "expected 'tracked', 'local-exclude' or 'external'"
            ),
        }
    return _validate_config_root_payload(workspace_path, ignore_mode, config_root, taken_roots)


def _validate_config_root_payload(workspace_path, ignore_mode, config_root, taken_roots):
    if config_root is not None and not isinstance(config_root, str):
        return {
            "type": "error",
            "code": "invalid_config_root",
            "field": "config_root",
            "message": "config_root must be a string",
        }
    root_error = validate_config_root(workspace_path, config_root or None, list(taken_roots))
    if root_error is not None:
        return {
            "type": "error",
            "code": root_error.code,
            "field": "config_root",
            "message": root_error.message,
        }
    if ignore_mode is None and config_root:
        return None
    external = bool(config_root) and is_external(workspace_path, Path(config_root).expanduser())
    mode_error = validate_ignore_mode_for_root(parse_ignore_mode(ignore_mode), external)
    if mode_error is not None:
        return {
            "type": "error",
            "code": mode_error,
            "field": "ignore_mode",
            "message": (
                "An external config_root requires ignore_mode 'external'"
                if external
                else "ignore_mode 'external' requires an external config_root"
            ),
        }
    return None


def _validate_rename_project_payload(project_id, name) -> dict | None:
    if not isinstance(project_id, str) or not project_id:
        return {
            "type": "error",
            "message": "Missing required field: project_id",
            "field": "project_id",
        }
    if not isinstance(name, str) or not name:
        return {
            "type": "error",
            "message": "Missing required field: name",
            "field": "name",
        }
    return None


def _validate_remove_project_payload(project_id) -> dict | None:
    if not isinstance(project_id, str) or not project_id:
        return {
            "type": "error",
            "message": "Missing required field: project_id",
            "field": "project_id",
        }
    return None


def _runs_in_flight_error_payload(blocking_runs: list[dict]) -> dict:
    """Refuse a removal that would strand runs still in flight (AC-004).

    The message names every blocking run so the operator can go cancel or wait
    for the specific ones, rather than being told only that "something" is
    running.
    """
    subject = "run" if len(blocking_runs) == 1 else "runs"
    details = ", ".join(f"{run['id']} ({run['status']})" for run in blocking_runs)
    return {
        "type": "error",
        "code": "runs_in_flight",
        "message": (
            f"Project has {len(blocking_runs)} non-terminal {subject}: {details}. "
            "Wait for them to finish or cancel them before removing the project."
        ),
        "field": "project_id",
        "runs": blocking_runs,
    }


def _third_party_pack_error(message: str, *, field: str | None = None) -> dict:
    """Return one `error` frame for a malformed `install_third_party_pack` request."""
    payload: dict = {"type": "error", "message": message}
    if field is not None:
        payload["field"] = field
    return payload


def _parse_third_party_pack_entry(name: str, msg: dict) -> tuple[dict | None, dict | None]:
    """Validate and build one object-form `packs` entry from the wire message.

    Deep validation of the origin -- reachability, digest match, ref format --
    is the engine's job at fetch time (`pack_sources.parse_origin` in the
    pipeline package); this only checks the request names exactly one origin
    kind with non-empty fields, which is enough to write a well-formed entry
    and route it correctly. The server does not import `pack_sources` directly:
    the server and pipeline engine integrate only through the CLI/subprocess
    contract (see `packs.py` header), never by importing each other's code.

    Returns:
        `(entry, None)` on success, or `(None, error_frame)` when the request
        is malformed.
    """
    origin = msg.get("origin")
    sha256 = msg.get("sha256")
    git = msg.get("git")
    ref = msg.get("ref")
    declares_artifact = origin is not None or sha256 is not None
    declares_git = git is not None or ref is not None

    if declares_artifact and declares_git:
        return None, _third_party_pack_error(
            "declares both an artifact origin ('origin'/'sha256') and a git "
            "origin ('git'/'ref'); supply exactly one"
        )
    if not declares_artifact and not declares_git:
        return None, _third_party_pack_error(
            "names no origin: supply 'origin' plus 'sha256' for an HTTPS "
            "artifact, or 'git' plus 'ref' for a git repository"
        )

    signature_fields, signature_error = _parse_third_party_pack_signature(msg)
    if signature_error is not None:
        return None, signature_error

    if declares_artifact:
        if not isinstance(origin, str) or not origin.strip():
            return None, _third_party_pack_error(
                "'origin' must be a non-empty HTTPS URL", field="origin"
            )
        if not isinstance(sha256, str) or not sha256.strip():
            return None, _third_party_pack_error(
                "'sha256' must be a non-empty digest", field="sha256"
            )
        return {
            "name": name,
            "origin": origin.strip(),
            "sha256": sha256.strip(),
            **signature_fields,
        }, None

    if not isinstance(git, str) or not git.strip():
        return None, _third_party_pack_error(
            "'git' must be a non-empty repository URL", field="git"
        )
    if not isinstance(ref, str) or not ref.strip():
        return None, _third_party_pack_error("'ref' must be a non-empty commit SHA", field="ref")
    return {"name": name, "git": git.strip(), "ref": ref.strip(), **signature_fields}, None


def _parse_third_party_pack_signature(msg: dict) -> tuple[dict, dict | None]:
    """Validate the wire message's optional `publisher` / `signature` pair.

    Deep verification (does the signature actually verify against a trusted
    key) is the engine's job at install time; this only enforces the
    both-or-neither shape so a half-declared signature is refused before
    anything is written -- a failed install already rolls the whole
    declaration back via `remove_required_pack_entry`.

    Returns:
        `(fields, None)` where `fields` is `{"publisher": ..., "signature":
        ...}` or `{}` when neither was supplied, or `({}, error_frame)` when
        the pair is malformed.
    """
    publisher = msg.get("publisher")
    signature = msg.get("signature")

    if publisher is None and signature is None:
        return {}, None
    if publisher is None or signature is None:
        return {}, _third_party_pack_error(
            "'publisher' and 'signature' must both be present or both absent",
            field="publisher" if signature is not None else "signature",
        )
    if not isinstance(publisher, str) or not publisher.strip():
        return {}, _third_party_pack_error(
            "'publisher' must be a non-empty string", field="publisher"
        )
    if not isinstance(signature, str) or not signature.strip():
        return {}, _third_party_pack_error(
            "'signature' must be a non-empty string", field="signature"
        )
    return {"publisher": publisher.strip(), "signature": signature.strip()}, None


def _check_project_collisions(
    project_registry: ProjectRegistry, name: str, workspace_path: str
) -> dict | None:
    if project_registry.get_by_name(name) is not None:
        return {
            "type": "error",
            "message": f"Project name already registered: {name!r}",
            "field": "name",
        }
    if project_registry.get_by_workspace_path(workspace_path) is not None:
        return {
            "type": "error",
            "message": (f"Workspace path already registered: {workspace_path!r}"),
            "field": "workspace_path",
        }
    return None


def _collision_error_payload(exc: ProjectCollisionError) -> dict:
    return {
        "type": "error",
        "message": str(exc),
        "field": exc.field,
    }


def _validate_allowlist_target(project_id, email) -> dict | None:
    """Validate the ``project_id`` / ``email`` pair shared by allowlist handlers.

    Returns a structured ``error`` envelope on failure, ``None`` when valid.
    """
    if not isinstance(project_id, str) or not project_id:
        return {
            "type": "error",
            "code": "missing_field",
            "message": "Missing required field: project_id",
            "field": "project_id",
        }
    if not isinstance(email, str) or not email:
        return {
            "type": "error",
            "code": "missing_field",
            "message": "Missing required field: email",
            "field": "email",
        }
    return None


def _declared_capabilities(row: AddonIdentityRow | None) -> list[dict] | None:
    """The capability entries a stored manifest declared, or ``None`` without one."""
    if row is None or row.manifest is None:
        return None
    stored = json.loads(row.manifest)
    return list(stored.get("capabilities", []))


def _stored_pack_dependencies(
    row: AddonIdentityRow | None,
) -> tuple[PackDependency, ...] | None:
    """The pack dependencies a stored manifest declared, or ``None`` without one.

    ``None`` covers both "no manifest" and "a manifest that never mentioned the
    field": neither states a prerequisite, and inventing an empty declaration
    for them would report a satisfied check that was never made.
    """
    if row is None or row.manifest is None:
        return None
    stored = json.loads(row.manifest)
    declared = stored.get("pack_dependencies")
    if declared is None:
        return None
    return tuple(
        PackDependency(
            capability=entry["capability"],
            kind=CapabilityKind(entry["kind"]) if entry.get("kind") else None,
        )
        for entry in declared
    )


def _sorted_triples(triples: set[tuple[str, str, str]]) -> list[dict]:
    """Render a set of (capability, scope, pack) triples as sorted wire entries.

    ``pack`` is omitted (``None``) when it is ``NO_PACK`` -- the entry it came
    from was unqualified, so the rendered shape matches a manifest declaration
    or a grant that never mentioned a pack.
    """
    return [
        {"capability": capability, "scope": scope, "pack": pack or None}
        for capability, scope, pack in sorted(triples)
    ]


def _validate_addon_identity(identity) -> dict | None:
    """Validate the ``identity`` field shared by every add-on handler."""
    if not isinstance(identity, str) or not identity:
        return {
            "type": "error",
            "code": "missing_field",
            "message": "Missing required field: identity",
            "field": "identity",
        }
    return None


def _parse_addon_capability(value) -> Capability | None:
    """Parse a wire capability value, returning ``None`` when it is not one."""
    if not isinstance(value, str):
        return None
    try:
        return parse_capability(value)
    except CapabilityValueError:
        return None


def _invalid_capability_error(value) -> dict:
    valid = "|".join(capability.value for capability in Capability)
    return {
        "type": "error",
        "code": "invalid_capability_value",
        "message": f"capability must be one of {valid}, got {value!r}",
        "field": "capability",
    }


def _parse_pack_capability(value) -> PackSandboxCapability | None:
    """Parse a wire pack-capability value, returning ``None`` when it is not one."""
    if not isinstance(value, str):
        return None
    try:
        return parse_pack_sandbox_capability(value)
    except PackSandboxCapabilityValueError:
        return None


# Pack capabilities matched against the exact pack only: an unqualified grant would carry
# the capability over to every pack, so the grant API requires a pack for them.
_EXACT_PACK_CAPABILITIES = frozenset({PackSandboxCapability.GENERATED_EXECUTABLES})


def _pack_required_error(capability: PackSandboxCapability) -> dict:
    return {
        "type": "error",
        "code": "pack_required",
        "message": (
            f"the {capability.value!r} capability is granted per pack and matched exactly; "
            "name the pack it is granted to"
        ),
        "field": "pack",
    }


def _invalid_pack_capability_error(value) -> dict:
    valid = "|".join(capability.value for capability in PackSandboxCapability)
    return {
        "type": "error",
        "code": "invalid_capability_value",
        "message": f"capability must be one of {valid}, got {value!r}",
        "field": "capability",
    }


def _parse_optional_pack(value: object) -> tuple[str, dict | None]:
    """Parse the optional ``pack`` field shared by the grant add/revoke handlers.

    Returns ``(pack, None)`` on success -- ``pack`` is ``NO_PACK`` when the
    field was omitted, which is the unqualified grant this requirement leaves
    unchanged (AC-001) -- or ``(NO_PACK, error)`` when a non-``None`` value was
    not a non-empty string.
    """
    if value is None:
        return NO_PACK, None
    if not isinstance(value, str) or not value:
        return NO_PACK, {
            "type": "error",
            "code": "invalid_pack_value",
            "message": "pack must be a non-empty string when present",
            "field": "pack",
        }
    return value, None


def _missing_scope_error() -> dict:
    return {
        "type": "error",
        "code": "missing_field",
        "message": (
            f"Missing required field: scope (a project id, or {GLOBAL_SCOPE!r} for every workspace)"
        ),
        "field": "scope",
    }


def _publisher_wire(row: "AddonIdentityRow") -> dict:
    """Return an add-on identity row's publisher status in the wire shape.

    Absence is never rendered as a passed check: a row with no verified
    publisher on record reports ``{"status": "unsigned"}``, never a status
    that could be mistaken for a claim the server actually verified.
    """
    if row.publisher_id is not None and row.publisher_name is not None:
        return {
            "status": "verified",
            "id": row.publisher_id,
            "name": row.publisher_name,
        }
    return {"status": "unsigned"}


def _addon_subject(identity: str) -> str:
    """The session subject that only a sign-in with the credential of an add-on gets."""
    return f"addon:{identity}"


def _addon_sessions_not_removed_error(identity: str) -> dict:
    return {
        "type": "error",
        "code": "addon_sessions_not_removed",
        "message": (
            f"the old sessions of {identity} could not be removed because the database is "
            "busy; nothing was changed, try again"
        ),
        "field": "identity",
        "identity": identity,
    }


def _addon_not_registered_error(identity: str) -> dict:
    return {
        "type": "error",
        "code": "addon_not_registered",
        "message": f"{identity} is not a registered add-on identity",
        "field": "identity",
    }


# bug-002 (REQ-UI-083): the id of the request currently being dispatched on
# this connection, so an `error` reply can name the request that caused it.
#
# A client multiplexes many one-shot requests over a single socket. Without a
# correlation id on the error path, the only safe reading of an error frame is
# "one of my outstanding requests failed", which forces the client to fail all
# of them -- so an error genuinely caused by request A surfaces as a spurious
# failure of unrelated request B that was merely in flight at the same time.
#
# The value is the client's own opaque `request_id`, echoed back untouched.
# `_send` stamps it on `error` frames, and `_handle_runs_list` also reads it to
# echo it on the `runs_list` success reply (REQ-BUG-039). A request that carries
# none leaves it unset and both replies are emitted without the member.
_current_request_id: ContextVar[str | None] = ContextVar(
    "artalized_current_request_id", default=None
)


async def _send_upgrade_refusal(
    ws: ServerConnection, refusal: UpgradeInProgressError | str
) -> None:
    """Tell the caller that nothing starts during a server upgrade."""
    await _send(ws, upgrade_error("upgrade_in_progress", str(refusal)))


async def _send(ws: ServerConnection, message: dict) -> None:
    if message.get("type") == "error" and "request_id" not in message:
        request_id = _current_request_id.get()
        if request_id is not None:
            message = {**message, "request_id": request_id}
    await ws.send(json.dumps(message))


def incident_sub_run_scope(run_id: str) -> str | None:
    """The sub-pipeline scope of an incident's stored run id, ``None`` for the run's own incident.

    The engine stores a nested sub-pipeline run's incident under ``<run id>/<scope>``
    (for example ``<run>/<uuid>#attempt2``); the part after the first ``/`` is the scope.
    """
    _run_id, separator, scope = run_id.partition("/")
    return scope if separator and scope else None


def _incident_to_wire(incident: dict) -> dict:
    """Render an engine incident row for the wire.

    The stored `resolved` flag is a SQLite integer; clients receive a
    boolean. The transient `created` flag is implementation detail and stays
    off the wire.

    `incident_key` is the escalation contract's stable per-incident
    identity. It is derived from the row's own content
    rather than stored, so it can never drift from the row it describes, and it
    is what lets a consumer make its escalation idempotent across repeated
    occurrences, a replayed signal, and a server restart — none of which the
    row-number `id` survives across stores. The key is attached by
    `run_monitor._incident_row_to_dict`, the single renderer every incident read
    path passes through, so the wire and the engine's own headless output carry
    one identity rather than two computations of it (bug-003).
    `failure_signature` — withheld by REQ-SERVER-028 — accompanies it so a
    consumer can correlate the key back to the normalized failure text it
    hashes.
    """
    return {
        "id": incident["id"],
        "incident_key": incident["incident_key"],
        "run_id": incident["run_id"],
        "scope": incident_sub_run_scope(incident["run_id"]),
        "pipeline_id": incident["pipeline_id"],
        # REQ-BUG-016: the owning run's registry pipeline id, None when the run
        # row no longer exists -- the id a client opens the run's pipeline with.
        "run_pipeline_id": incident.get("run_pipeline_id"),
        "node_id": incident["node_id"],
        "node_type": incident["node_type"],
        "failure_signature": incident["failure_signature"],
        "failure_reason": incident["failure_reason"],
        "output_detail": incident["output_detail"],
        "severity": incident["severity"],
        "resolved": bool(incident["resolved"]),
        "suggested_fix": incident["suggested_fix"],
        # REQ-UI-115: the Agent Watchdog's recorded attempt count (None when no
        # watchdog was involved) and, when an enabled watchdog did not attempt
        # recovery, the structured reason (None otherwise).
        "attempts": incident.get("attempts"),
        "watchdog_not_attempted": watchdog_not_attempted(
            incident.get("attempts"), incident["suggested_fix"]
        ),
        "occurrence_count": incident["occurrence_count"],
        # REQ-CLI-035: tokens the Agent Watchdog's recovery spent (None when none recorded).
        "budget_consumed": incident.get("budget_consumed"),
        "created_at": incident["created_at"],
        "last_occurred_at": incident["last_occurred_at"],
    }


def _audit_event_to_wire(event: AuditEvent) -> dict:
    """Serialise an ``AuditEvent`` to its on-the-wire JSON object.

    The full field set is emitted so ``audit_show`` returns the complete payload
    (AC-003) and ``audit_list`` rows carry enough for the CLI table without a
    second round trip.
    """
    return {
        "id": event.id,
        "event_type": event.event_type,
        "timestamp": event.timestamp,
        "caller_identity": event.caller_identity,
        "client_kind": event.client_kind,
        "source_endpoint": event.source_endpoint,
        "code": event.code,
        "node_id": event.node_id,
        "requested_resource": event.requested_resource,
        "reason": event.reason,
    }


# The review and stub CLIs run as ``sys.executable -m artalized_pipeline.cli``, so the
# server stays decoupled from the pipeline package's internal module layout. The module is
# resolved from the server interpreter's environment (a source checkout and a uv tool
# install alike); the subprocess runs from the workspace root, which always exists.


class _ReviewInvocationError:
    """Sentinel returned by ``_invoke_review_cli`` when the subprocess fails.

    Carries a short ``code`` (``"not_found"`` / ``"review_failed"``) and a
    human-readable ``message`` so the WebSocket handler can forward both
    into the structured error envelope without re-deriving them.
    """

    __slots__ = ("code", "message")

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message


def _invoke_review_cli(
    workspace_root: Path,
    pipeline_path: Path,
) -> dict | _ReviewInvocationError:
    """Run ``artalized-engine review`` against ``pipeline_path`` and return its JSON.

    The installed ``artalized_pipeline`` package is invoked with the workspace root as
    its working directory. Spawned synchronously; callers run this via
    ``asyncio.to_thread`` so the event loop stays free. Exit codes 0 and 1 both indicate the reviewer ran
    successfully and emitted a canonical JSON report — only the fatal-count
    differs. Any other exit code, missing stdout, or unparsable JSON becomes
    a :class:`_ReviewInvocationError`.
    """
    if not pipeline_path.exists():
        return _ReviewInvocationError("not_found", f"Pipeline file not found: {pipeline_path}")
    cmd = [
        sys.executable,
        "-m",
        "artalized_pipeline.cli",
        *engine_config_root_args(workspace_root),
        "review",
        str(pipeline_path),
        "--workspace",
        str(workspace_root),
        "--format",
        "json",
    ]
    try:
        result = subprocess.run(
            cmd,
            cwd=str(workspace_root),
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except OSError as exc:
        return _ReviewInvocationError("review_failed", f"Failed to invoke reviewer: {exc}")
    if result.returncode not in (0, 1):
        return _ReviewInvocationError(
            "review_failed",
            f"Reviewer exited with code {result.returncode}: {result.stderr.strip()}",
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        return _ReviewInvocationError(
            "review_failed",
            f"Reviewer produced non-JSON output: {exc}",
        )


class _StubRunInvocationError:
    """Sentinel returned by ``_invoke_stub_run_cli`` when the subprocess fails.

    Mirrors :class:`_ReviewInvocationError`; kept as its own type rather than
    reused because the two report on unrelated CLI subcommands and their
    ``code`` values are not interchangeable.
    """

    __slots__ = ("code", "message")

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message


def _invoke_stub_run_cli(
    workspace_root: Path,
    pipeline_path: Path,
) -> dict | _StubRunInvocationError:
    """Run ``artalized-engine stub-run`` against ``pipeline_path`` and return its JSON.

    Mirrors :func:`_invoke_review_cli` exactly (REQ-PIPELINE-071 AC-007: the
    server reaches this mode through the same CLI subprocess pattern review
    already uses, so both stay reachable "on the same terms"). Exit codes 0
    and 1 both indicate the stub run completed and emitted a canonical JSON
    report -- only whether every path passed differs; any other exit code,
    missing stdout, or unparsable JSON becomes a
    :class:`_StubRunInvocationError`.
    """
    if not pipeline_path.exists():
        return _StubRunInvocationError("not_found", f"Pipeline file not found: {pipeline_path}")
    cmd = [
        sys.executable,
        "-m",
        "artalized_pipeline.cli",
        *engine_config_root_args(workspace_root),
        "stub-run",
        str(pipeline_path),
        "--workspace",
        str(workspace_root),
        "--format",
        "json",
    ]
    try:
        result = subprocess.run(
            cmd,
            cwd=str(workspace_root),
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return _StubRunInvocationError("stub_run_failed", f"Failed to invoke stub run: {exc}")
    if result.returncode not in (0, 1):
        return _StubRunInvocationError(
            "stub_run_failed",
            f"Stub run exited with code {result.returncode}: {result.stderr.strip()}",
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        return _StubRunInvocationError(
            "stub_run_failed",
            f"Stub run produced non-JSON output: {exc}",
        )


def _invoke_stub_coverage_generate_cli(
    workspace_root: Path,
    pipeline_path: Path,
) -> dict | _StubRunInvocationError:
    """Run ``artalized-engine stub-coverage-generate`` and return its JSON.

    Used by the implicit write triggers (`_handle_pipeline_write`,
    `_reconcile_pack_pipelines`) to reconcile the coverage artifact
    (REQ-PIPELINE-071 AC-011/AC-012) -- the open trigger never calls this
    (AC-012: read-only, writes nothing).

    The artifact is written beside the pipeline, so only a pipeline the
    workspace owns is reconciled. One resolved from a shipped layer outside the
    workspace -- the platform's installed packs -- is read-only to this server:
    reconciling it would write into the installation (or, in a development
    checkout, into the repository's own ``packs/`` tree).
    """
    if not pipeline_path.exists():
        return _StubRunInvocationError("not_found", f"Pipeline file not found: {pipeline_path}")
    if not is_within_workspace_or_config_root(pipeline_path, workspace_root):
        return _StubRunInvocationError(
            "outside_workspace",
            f"Pipeline {pipeline_path} lies outside workspace {workspace_root}; "
            f"a shipped layer's coverage artifact is not this server's to write",
        )
    cmd = [
        sys.executable,
        "-m",
        "artalized_pipeline.cli",
        *engine_config_root_args(workspace_root),
        "stub-coverage-generate",
        str(pipeline_path),
        "--workspace",
        str(workspace_root),
        "--format",
        "json",
    ]
    try:
        result = subprocess.run(
            cmd,
            cwd=str(workspace_root),
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return _StubRunInvocationError(
            "stub_run_failed", f"Failed to invoke stub coverage generation: {exc}"
        )
    if result.returncode != 0:
        return _StubRunInvocationError(
            "stub_run_failed",
            f"Stub coverage generation exited with code {result.returncode}: "
            f"{result.stderr.strip()}",
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        return _StubRunInvocationError(
            "stub_run_failed",
            f"Stub coverage generation produced non-JSON output: {exc}",
        )


def _stub_run_warning_text(workspace_root: Path, pipeline_path: Path) -> str | None:
    """Best-effort stubbed-run check for an implicit trigger (open/save).

    REQ-PIPELINE-071 AC-010: every trigger surfaces its result as a warning
    naming the failing path and node, but never refuses the action -- so
    this NEVER raises. Returns `None` when the pipeline cannot even be
    resolved for a stub run (e.g. it is not yet a valid pipeline at all,
    which the ordinary read/write path already tolerates) or when the run
    passed clean with nothing to warn about.
    """
    try:
        report = _invoke_stub_run_cli(workspace_root, pipeline_path)
    except Exception:  # pragma: no cover - defensive: never blocks the trigger
        return None
    if isinstance(report, _StubRunInvocationError):
        return None
    failing = [r for r in report.get("paths", []) if r.get("status") != "pass"]
    unreachable = report.get("unreachable_branches", [])
    non_derivable = report.get("non_derivable_fanouts", [])
    if not failing and not unreachable and not non_derivable:
        return None
    parts: list[str] = []
    if failing:
        named = ", ".join(f"{r['path_id']} (node '{r['forced_node_id']}')" for r in failing)
        parts.append(f"{len(failing)} stub-run path(s) failed: {named}")
    if unreachable:
        named = ", ".join(f"{b['node_id']}={b['channel']}" for b in unreachable)
        parts.append(f"unreachable declared branch(es): {named}")
    if non_derivable:
        parts.append(f"non-derivable dynamic fan-out arity: {', '.join(non_derivable)}")
    return "; ".join(parts)
