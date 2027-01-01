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

"""Pure supervision logic shared by the stage scripts of the `pipeline-supervisor` pipeline.

Every deterministic supervision step (REQ-CLI-035) runs as a script node at zero tokens, and
this module holds what those steps decide. Nothing here reaches a server directly: every read
goes through the public ``artalized`` CLI, handed in as a ``run_command`` callable so a test
passes fake JSON and a script passes :func:`default_run_command`.

Stdlib only. The stage scripts (``preflight.py``, ``snapshot.py``, ``launch.py``, ``watch.py``,
``evidence.py``, ``reproduce.py``, ``cleanup.py``, ``usage.py``) each read their inputs from
``$ARTALIZED_INPUT_FILE``, write typed outputs to ``$ARTALIZED_OUTPUT_FILE`` and need only these
sandbox capabilities, which the pipeline declares:

- ``network: true`` and ``executables: [artalized, git]`` on every stage that calls the CLI or
  git (all except the pure computations inside ``preflight``'s table build);
- the credential that carries the server address and session (``ARTALIZED_SERVER_URL``,
  ``cli/artalized_cli/config.py`` ``ENV_SERVER_URL``) on the stages that call the CLI.

No stage sets, grants or forwards a credential, and none launches anything except ``launch``
and the one reproduction run of ``reproduce``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Defaults (REQ-CLI-035 D-4).
DEFAULT_POLL_INTERVAL_SECONDS = 30
MAX_POLL_INTERVAL_SECONDS = 30
DEFAULT_DIALOG_THRESHOLD_SECONDS = 300
DEFAULT_PROGRESS_THRESHOLD_SECONDS = 300

#: The first public API version that serves every field the watch stage needs.
MINIMUM_PUBLIC_API_VERSION = "1.10.0-alpha"

#: The fields the watch stage refuses to run without, by the wire message that serves them.
FIELD_RUN_WATCHDOG = "runs.get run.watchdog"
FIELD_LAST_OUTPUT_AT = "runs.get node_runs[].last_output_at"
FIELD_GATE_CREATED_AT = "hitl.get_chunk created_at"
FIELD_GATE_REPROMPT = "hitl.get_chunk reprompt"

# Stall kinds.
STALL_UNANSWERED_DIALOG = "unanswered_dialog"
STALL_REASKED_ANSWER = "reasked_answer"
STALL_NO_PROGRESS = "no_progress"

# Classification tokens (the exact words the classify contract and the skill share).
CLASS_DRIVER_OR_FIXTURE = "driver_or_fixture"
CLASS_PRODUCT = "product"
CLASS_ENVIRONMENT = "environment_or_configuration"
CLASS_UNCLASSIFIED = "unclassified"
CLASSIFICATIONS = (
    CLASS_DRIVER_OR_FIXTURE,
    CLASS_PRODUCT,
    CLASS_ENVIRONMENT,
    CLASS_UNCLASSIFIED,
)
REASON_NO_ZERO_SPEND_REPRODUCTION = "no_zero_spend_reproduction"
REASON_REPRODUCTION_REFUSED = "reproduction_refused"

#: Engine failure classes (``pipeline/artalized_pipeline/failure_diagnostic.py``) no code edit repairs.
ENVIRONMENTAL_FAILURE_CLASSES = frozenset(
    {
        "tool_permission_denied",
        "assistant_login_missing",
        "git_remote_unavailable",
        "sandbox_refusal",
    }
)
FAILURE_CLASS_CODE_OR_DEFINITION = "code_or_definition"

TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "incomplete"})
_NODE_NOT_COMPLETED_STATUSES = frozenset({"failed", "cancelled", "running", "hitl_needed"})
_AI_NODE_TYPES = frozenset({"agent", "agent_router"})
_TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "thinking_tokens",
)
_RUN_ID_IN_TRIGGER_OUTPUT = re.compile(r"\(run ([^)\s]+)\)")
USAGE_NOT_RECORDED = "usage not recorded"
UNMEASURED = "unmeasured"


class SupervisionError(Exception):
    """A supervision stage refused or could not complete; the message names why."""


class MissingFieldError(SupervisionError):
    """The connected server does not serve a field a stage needs."""

    def __init__(self, fields: Sequence[str], where: str = "") -> None:
        self.fields = list(fields)
        suffix = f" ({where})" if where else ""
        super().__init__(
            "the connected server does not serve required public API field(s): "
            f"{', '.join(self.fields)}{suffix}; upgrade the server to public API version "
            f"{MINIMUM_PUBLIC_API_VERSION} or later"
        )


@dataclass(frozen=True)
class CommandResult:
    """Outcome of one external command."""

    returncode: int
    stdout: str = ""
    stderr: str = ""


CommandRunner = Callable[[Sequence[str]], CommandResult]


def default_run_command(argv: Sequence[str], *, cwd: str | None = None) -> CommandResult:
    """Run ``argv`` and capture its output; a missing executable is a result, not a crash."""
    try:
        completed = subprocess.run(list(argv), capture_output=True, text=True, check=False, cwd=cwd)
    except OSError as error:
        return CommandResult(returncode=127, stderr=f"could not run {argv[0]}: {error}")
    return CommandResult(completed.returncode, completed.stdout, completed.stderr)


def read_json_command(run_command: CommandRunner, argv: Sequence[str]) -> Any:
    """Run a CLI verb that prints JSON and return the parsed value."""
    result = run_command(argv)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise SupervisionError(f"`{' '.join(argv)}` failed with exit {result.returncode}: {detail}")
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise SupervisionError(f"`{' '.join(argv)}` did not print JSON: {error}") from error


def parse_non_negative_int(raw: Any, name: str, default: int | None) -> int | None:
    """Parse an optional integer input; blank means ``default``."""
    text = "" if raw is None else str(raw).strip()
    if not text:
        return default
    try:
        value = int(text)
    except ValueError as error:
        raise SupervisionError(f"input '{name}' must be a whole number (got {text!r})") from error
    if value < 0:
        raise SupervisionError(f"input '{name}' must not be negative (got {value})")
    return value


def parse_timestamp(text: str) -> datetime:
    """Parse an ISO-8601 timestamp; a value without a zone is read as UTC."""
    cleaned = text.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    moment = datetime.fromisoformat(cleaned)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment


def total_tokens(usage: Mapping[str, Any] | None) -> int | None:
    """Sum the token counts a usage object reports; ``None`` when it reports none."""
    reported = [
        usage[name]
        for name in _TOKEN_FIELDS
        if usage and isinstance(usage.get(name), int) and not isinstance(usage.get(name), bool)
    ]
    return sum(reported) if reported else None


# ---------------------------------------------------------------------------
# Preflight (AC-001)
# ---------------------------------------------------------------------------


def pack_source_directories(environment: Mapping[str, str]) -> list[Path]:
    """Directories that hold packs outside the workspace: the platform, authored and personal sources.

    A first-party pack is never copied into the workspace, so its definitions sit beside this
    pack's own root (`ARTALIZED_PACK_ROOT`) or under the pack-source override variables.
    """
    candidates: list[Path] = []
    pack_root = environment.get("ARTALIZED_PACK_ROOT", "").strip()
    if pack_root:
        candidates.append(Path(pack_root).parent)
    for variable in (
        "ARTALIZED_PACK_SOURCE",
        "ARTALIZED_AUTHORED_PACK_SOURCE",
        "ARTALIZED_PERSONAL_PACK_SOURCE",
    ):
        value = environment.get(variable, "").strip()
        if value:
            candidates.append(Path(value))
    return [candidate for candidate in candidates if candidate.is_dir()]


def locate_pipeline_file(
    workspace_root: Path, reference: str, pack_sources: Sequence[Path] = ()
) -> Path | None:
    """Find the YAML a ``<pack>:<name>`` or bare reference names.

    The workspace is searched first, then each of `pack_sources`, where a qualified reference
    reads `<source>/<pack>/pipelines/<name>.yaml` and a bare one any pack of the source.
    """
    pack, _, name = reference.strip().rpartition(":")
    name = name.strip()
    patterns = (
        f".artalized/pipelines/{name}.yaml",
        f".artalized/packs-fetched/*/pipelines/{name}.yaml",
        f"packs/*/pipelines/{name}.yaml",
        f"pipelines/{name}.yaml",
        f"**/pipelines/{name}.yaml",
    )
    for pattern in patterns:
        for candidate in sorted(workspace_root.glob(pattern)):
            if candidate.is_file():
                return candidate
    source_pattern = f"{pack.strip()}/pipelines/{name}.yaml" if pack else f"*/pipelines/{name}.yaml"
    for source in pack_sources:
        for candidate in sorted(source.glob(source_pattern)):
            if candidate.is_file():
                return candidate
    return None


def _node_references(node: Mapping[str, Any]) -> set[str]:
    """Node ids a node consumes, from ``${nodes.<id>...}`` references and explicit ordering."""
    referenced = set(re.findall(r"\$\{nodes\.([A-Za-z0-9_\-]+)", json.dumps(node, default=str)))
    for key in ("depends_on", "after", "needs"):
        value = node.get(key)
        if isinstance(value, list):
            referenced.update(str(item) for item in value)
        elif isinstance(value, str):
            referenced.add(value)
    return referenced


def topological_order(nodes: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """Node ids in dependency order, keeping declaration order among independent nodes."""
    pending = {
        node_id: _node_references(node) & set(nodes) - {node_id} for node_id, node in nodes.items()
    }
    ordered: list[str] = []
    while pending:
        ready = [node_id for node_id, deps in pending.items() if deps <= set(ordered)]
        if not ready:
            ready = list(pending)[:1]
        for node_id in ready:
            ordered.append(node_id)
            del pending[node_id]
    return ordered


def _declared_credentials(node: Mapping[str, Any]) -> list[str]:
    capabilities = node.get("capabilities")
    credentials = capabilities.get("credentials") if isinstance(capabilities, dict) else None
    return [str(item) for item in credentials] if isinstance(credentials, list) else []


def plan_stages(
    pipeline_document: Mapping[str, Any],
    *,
    binding_profile: str = "",
) -> list[dict[str, Any]]:
    """List the target's stages in order with what each spends, needs and is allowed to run.

    A stage spends tokens when it invokes an AI tool (agent or agent_router) and
    the run is not on the mock binding profile. Its timeout is the node-declared
    ``timeout_seconds`` (or ``timeout``), else None: a step has no time limit by default.
    """
    pipeline = pipeline_document.get("pipeline", pipeline_document)
    nodes = pipeline.get("nodes") or {}
    if isinstance(nodes, list):
        nodes = {str(node.get("id")): node for node in nodes if isinstance(node, dict)}
    profile = binding_profile or str(pipeline.get("binding_profile") or "")
    stages: list[dict[str, Any]] = []
    for node_id in topological_order(nodes):
        node = nodes[node_id]
        declared_timeout = node.get("timeout_seconds", node.get("timeout"))
        timeout = (
            int(declared_timeout)
            if isinstance(declared_timeout, (int, float)) and not isinstance(declared_timeout, bool)
            else None
        )
        stages.append(
            {
                "id": node_id,
                "type": str(node.get("type", "")),
                "spends_tokens": str(node.get("type", "")) in _AI_NODE_TYPES and profile != "mock",
                "credentials": _declared_credentials(node),
                "timeout_seconds": timeout,
            }
        )
    return stages


def measured_tokens_by_node(rollup: Mapping[str, Any]) -> dict[str, int]:
    """Map a node id to its measured mean-free total from a ``pipeline_audit`` reply.

    Reads the top-level (depth 0) rows only; ``node_identity`` is ``<pack>:<pipeline>/<node id>``.
    """
    measured: dict[str, int] = {}
    for node in rollup.get("nodes", []):
        if node.get("sub_run_depth", 0) not in (0, None):
            continue
        tokens = (((node.get("aggregates") or {}).get("tokens") or {}).get("total") or {}).get(
            "total"
        )
        identity = str(node.get("node_identity") or "")
        if isinstance(tokens, (int, float)) and not isinstance(tokens, bool) and identity:
            measured[identity.rsplit("/", 1)[-1]] = int(tokens)
    return measured


@dataclass
class PreflightReport:
    """The zero-spend preflight a chat agent relays before authorizing a run."""

    rows: list[dict[str, Any]]
    spends_tokens: bool
    needs_credentials: bool
    missing_credentials: list[str]
    ceiling_refused: bool = False
    ceiling_message: str = ""
    unmeasured_stages: list[str] = field(default_factory=list)

    @property
    def requires_authorization(self) -> bool:
        return self.spends_tokens or self.needs_credentials

    def table_lines(self) -> list[str]:
        """The table as text: stage, expected tokens or ``unmeasured``, timeout seconds or ``none``."""
        header = ("stage", "expected_tokens", "timeout_seconds")
        body = [
            (row["stage"], str(row["expected_tokens"]), str(row["timeout_seconds"] or "none"))
            for row in self.rows
        ]
        widths = [max(len(line[column]) for line in [header, *body]) for column in range(3)]
        return [
            "  ".join(cell.ljust(widths[column]) for column, cell in enumerate(line)).rstrip()
            for line in [header, *body]
        ]

    def as_outputs(self) -> dict[str, Any]:
        return {
            "requires_authorization": self.requires_authorization,
            "ceiling_refused": self.ceiling_refused,
            "spends_tokens": self.spends_tokens,
            "needs_credentials": self.needs_credentials,
            "missing_credentials": json.dumps(self.missing_credentials),
            "unmeasured_stages": json.dumps(self.unmeasured_stages),
            "table": json.dumps(self.rows),
            "table_text": "\n".join(self.table_lines()),
        }


def build_preflight(
    stages: Sequence[Mapping[str, Any]],
    measured: Mapping[str, int],
    *,
    spend_ceiling: int | None,
    session_credentials: Sequence[str],
) -> PreflightReport:
    """Decide what the target run will spend and need, and whether a ceiling stops it.

    A token-spending stage with no recorded execution is ``unmeasured``, never assumed zero;
    a stage that spends nothing is ``0``. The ceiling is compared with the first
    token-spending stage that has a measurement (in dependency order): a ceiling below it
    refuses the run before any node executes.
    """
    rows: list[dict[str, Any]] = []
    unmeasured: list[str] = []
    for stage in stages:
        if stage["spends_tokens"]:
            expected: int | str = measured.get(stage["id"], UNMEASURED)
            if expected == UNMEASURED:
                unmeasured.append(stage["id"])
        else:
            expected = 0
        rows.append(
            {
                "stage": stage["id"],
                "expected_tokens": expected,
                "timeout_seconds": stage["timeout_seconds"],
            }
        )
    declared = sorted({name for stage in stages for name in stage["credentials"]})
    missing = [name for name in declared if name not in set(session_credentials)]
    report = PreflightReport(
        rows=rows,
        spends_tokens=any(stage["spends_tokens"] for stage in stages),
        needs_credentials=bool(missing),
        missing_credentials=missing,
        unmeasured_stages=unmeasured,
    )
    first_measured = next(
        (
            row
            for stage, row in zip(stages, rows)
            if stage["spends_tokens"] and isinstance(row["expected_tokens"], int)
        ),
        None,
    )
    if (
        spend_ceiling is not None
        and first_measured is not None
        and spend_ceiling < first_measured["expected_tokens"]
    ):
        report.ceiling_refused = True
        report.ceiling_message = (
            f"spend ceiling {spend_ceiling} tokens is below the expected spend of the first "
            f"measured stage '{first_measured['stage']}' ({first_measured['expected_tokens']} "
            "tokens); nothing was launched"
        )
    return report


# ---------------------------------------------------------------------------
# Snapshot and launch
# ---------------------------------------------------------------------------


def file_sha256(path: Path) -> str | None:
    """Hex digest of a file, ``None`` when it does not exist."""
    if not path.is_file():
        return None
    return hashlib.sha256(path.read_bytes()).hexdigest()


def git_status_lines(run_command: CommandRunner, repo_root: Path) -> list[str]:
    """``git status --porcelain`` lines of the supervised repository."""
    result = run_command(["git", "-C", str(repo_root), "status", "--porcelain"])
    if result.returncode != 0:
        raise SupervisionError(f"git status failed in {repo_root}: {result.stderr.strip()}")
    return [line for line in result.stdout.splitlines() if line.strip()]


def take_snapshot(
    run_command: CommandRunner, repo_root: Path, override_files: Sequence[str]
) -> dict[str, Any]:
    """Record what cleanup compares against: HEAD, the porcelain status and override hashes."""
    head = run_command(["git", "-C", str(repo_root), "rev-parse", "HEAD"])
    return {
        "repo_root": str(repo_root),
        "head": head.stdout.strip() if head.returncode == 0 else "",
        "status": git_status_lines(run_command, repo_root),
        "override_hashes": {path: file_sha256(Path(path)) for path in override_files},
    }


def parse_run_id(trigger_output: str) -> str:
    """The run id ``artalized run -d`` prints as ``triggered <ref> (run <id>)``."""
    match = _RUN_ID_IN_TRIGGER_OUTPUT.search(trigger_output)
    if match is None:
        raise SupervisionError(f"could not read a run id from: {trigger_output.strip()!r}")
    return match.group(1)


def run_command_for_target(
    reference: str,
    target_inputs: Mapping[str, Any],
    *,
    binding_profile: str = "",
    detach: bool = True,
    non_interactive: bool = False,
) -> list[str]:
    """The ``artalized run`` argv that launches the target pipeline."""
    argv = ["artalized", "run", reference, "-d" if detach else "--attach"]
    if non_interactive:
        argv.append("--non-interactive")
    if binding_profile:
        argv.extend(["--binding-profile", binding_profile])
    for key, value in target_inputs.items():
        argv.extend(["--input", f"{key}={value}"])
    return argv


def launch_target(
    run_command: CommandRunner,
    reference: str,
    target_inputs: Mapping[str, Any],
    *,
    binding_profile: str = "",
) -> str:
    """Launch the target run and return its id."""
    argv = run_command_for_target(
        reference, target_inputs, binding_profile=binding_profile, detach=True
    )
    result = run_command(argv)
    if result.returncode != 0:
        raise SupervisionError(
            f"launching {reference} failed: {(result.stderr or result.stdout).strip()}"
        )
    return parse_run_id(result.stdout)


# ---------------------------------------------------------------------------
# Watch (AC-002, AC-007)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WatchSettings:
    """Polling interval and stall thresholds, in seconds."""

    poll_interval_seconds: int = DEFAULT_POLL_INTERVAL_SECONDS
    dialog_threshold_seconds: int = DEFAULT_DIALOG_THRESHOLD_SECONDS
    progress_threshold_seconds: int = DEFAULT_PROGRESS_THRESHOLD_SECONDS

    def __post_init__(self) -> None:
        if not 0 < self.poll_interval_seconds <= MAX_POLL_INTERVAL_SECONDS:
            raise SupervisionError(
                f"poll_interval_seconds must be between 1 and {MAX_POLL_INTERVAL_SECONDS} "
                f"(got {self.poll_interval_seconds}): a stall is reported within one interval"
            )


def parse_api_version(text: str) -> tuple[int, int, int]:
    """``major.minor.patch`` of a public API version string; a pre-release suffix is ignored."""
    match = re.match(r"^\s*(\d+)\.(\d+)\.(\d+)", text or "")
    if match is None:
        raise SupervisionError(f"unreadable public API version {text!r}")
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def check_api_version(version_text: str) -> None:
    """Refuse a server older than the first version that serves the watch stage's fields."""
    if parse_api_version(version_text) < parse_api_version(MINIMUM_PUBLIC_API_VERSION):
        raise MissingFieldError(
            [FIELD_GATE_CREATED_AT, FIELD_GATE_REPROMPT],
            where=f"server public API version {version_text} is below {MINIMUM_PUBLIC_API_VERSION}",
        )


def read_server_api_version(run_command: CommandRunner) -> str:
    """The connected server's public API version, from the ``server info`` verb."""
    info = read_json_command(run_command, ["artalized", "server", "info", "--json"])
    version = info.get("public_api_version") if isinstance(info, dict) else None
    if not isinstance(version, str) or not version:
        raise SupervisionError("`artalized server info` did not report a public_api_version")
    return version


def missing_run_fields(run: Mapping[str, Any]) -> list[str]:
    """Run-level fields the server did not serve: the watchdog key and per-node last output."""
    missing: list[str] = []
    if "watchdog" not in run:
        missing.append(FIELD_RUN_WATCHDOG)
    if any("last_output_at" not in node_run for node_run in run.get("node_runs", [])):
        missing.append(FIELD_LAST_OUTPUT_AT)
    return missing


def missing_gate_fields(gate: Mapping[str, Any]) -> list[str]:
    """Gate fields the server did not send; a gate that failed to load is not judged here."""
    if gate.get("error"):
        return []
    return [
        field_name
        for key, field_name in (
            ("created_at", FIELD_GATE_CREATED_AT),
            ("reprompt", FIELD_GATE_REPROMPT),
        )
        if key not in gate
    ]


def _stall(
    kind: str, gate_or_node: Mapping[str, Any], prompt: str | None, detail: str
) -> dict[str, Any]:
    return {
        "kind": kind,
        "node_id": gate_or_node.get("node_id"),
        "node_name": gate_or_node.get("node_name") or gate_or_node.get("node_id"),
        "prompt": prompt,
        "detail": detail,
    }


def detect_stalls(
    run: Mapping[str, Any], now: datetime, settings: WatchSettings
) -> list[dict[str, Any]]:
    """Stalls visible in one ``runs status --json`` payload.

    Raises :class:`MissingFieldError` when a field a stall kind needs is absent, so no kind is
    ever silently unobservable. A re-asked gate reports as ``reasked_answer`` (never also as
    ``unanswered_dialog``); a ``non_interactive`` run's waiting gate is unanswerable at once.
    """
    missing = missing_run_fields(run)
    for gate in run.get("gates", []):
        missing.extend(name for name in missing_gate_fields(gate) if name not in missing)
    if missing:
        raise MissingFieldError(missing, where="in the run state read from the server")

    stalls: list[dict[str, Any]] = []
    non_interactive = bool(run.get("non_interactive"))
    waiting_nodes = set()
    for gate in run.get("gates", []):
        if gate.get("error"):
            continue
        waiting_nodes.add(gate.get("node_run_id"))
        prompt = gate.get("question")
        if gate.get("reprompt"):
            stalls.append(
                _stall(
                    STALL_REASKED_ANSWER,
                    gate,
                    prompt,
                    "the engine refused the answer and asked again",
                )
            )
            continue
        age = (now - parse_timestamp(gate["created_at"])).total_seconds()
        if non_interactive:
            stalls.append(
                _stall(
                    STALL_UNANSWERED_DIALOG,
                    gate,
                    prompt,
                    "waiting on a dialog in a non_interactive run",
                )
            )
        elif age > settings.dialog_threshold_seconds:
            stalls.append(
                _stall(
                    STALL_UNANSWERED_DIALOG,
                    gate,
                    prompt,
                    f"unanswered for {int(age)}s (threshold {settings.dialog_threshold_seconds}s)",
                )
            )
    for node_run in run.get("node_runs", []):
        if node_run.get("status") != "running" or node_run.get("id") in waiting_nodes:
            continue
        reference = node_run.get("last_output_at") or node_run.get("start_timestamp")
        if not reference:
            continue
        idle = (now - parse_timestamp(reference)).total_seconds()
        if idle > settings.progress_threshold_seconds:
            stalls.append(
                _stall(
                    STALL_NO_PROGRESS,
                    node_run,
                    None,
                    f"no output for {int(idle)}s (threshold {settings.progress_threshold_seconds}s)",
                )
            )
    return stalls


def watch_run(
    run_id: str,
    run_command: CommandRunner,
    settings: WatchSettings,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    sleep: Callable[[float], None] = time.sleep,
    server_api_version: str | None = None,
    max_polls: int | None = None,
) -> dict[str, Any]:
    """Poll the run until it stalls or ends; return ``{"outcome", "stall", "stalls", "run_status"}``.

    Reads only the CLI's JSON (the public API): never a state database or a log file. A server
    that lacks a needed field refuses at the first poll (and at once when ``server_api_version``
    is below the minimum), before any polling loop starts.
    """
    if server_api_version is not None:
        check_api_version(server_api_version)
    polls = 0
    while True:
        run = read_json_command(run_command, ["artalized", "runs", "status", run_id, "--json"])
        stalls = detect_stalls(run, now(), settings)
        status = run.get("status")
        if stalls:
            return {"outcome": "stall", "stall": stalls[0], "stalls": stalls, "run_status": status}
        if status in TERMINAL_RUN_STATUSES:
            return {"outcome": "terminal", "stall": None, "stalls": [], "run_status": status}
        polls += 1
        if max_polls is not None and polls >= max_polls:
            return {"outcome": "polling_limit", "stall": None, "stalls": [], "run_status": status}
        sleep(settings.poll_interval_seconds)


# ---------------------------------------------------------------------------
# Evidence (AC-003, AC-004)
# ---------------------------------------------------------------------------


def _diagnostic_payload(raw_failure_diagnostic: Any) -> dict[str, Any]:
    """A persisted failure diagnostic as a mapping; empty when absent or unreadable."""
    payload = raw_failure_diagnostic
    if isinstance(raw_failure_diagnostic, str) and raw_failure_diagnostic:
        try:
            payload = json.loads(raw_failure_diagnostic)
        except json.JSONDecodeError:
            payload = None
    return payload if isinstance(payload, dict) else {}


def _failure_class(raw_failure_diagnostic: Any) -> tuple[str | None, str | None]:
    """The engine-recorded ``failure_class`` and its cause out of a persisted diagnostic."""
    payload = _diagnostic_payload(raw_failure_diagnostic)
    failure_class = payload.get("failure_class")
    cause = payload.get("configuration_finding_detail")
    return (
        failure_class if isinstance(failure_class, str) and failure_class else None,
        cause if isinstance(cause, str) and cause else None,
    )


def _node_type(node_run: Mapping[str, Any], dag_node_types: Mapping[Any, Any]) -> str | None:
    """The type of a node run's node.

    The engine's recorded diagnostic names it. Otherwise the dag names nodes by their key while
    a node run lists the node's uuid, so the run's ``short_id`` is tried after its ``node_id``.
    """
    recorded = _diagnostic_payload(node_run.get("failure_diagnostic")).get("node_type")
    if isinstance(recorded, str) and recorded:
        return recorded
    for key in (node_run.get("node_id"), node_run.get("short_id")):
        if key in dag_node_types:
            return dag_node_types[key]
    return None


def _incident_outcome_recorded(incident: Mapping[str, Any]) -> bool:
    return incident.get("attempts") is not None or bool(incident.get("watchdog_not_attempted"))


def decide_watchdog_pending(
    watchdog: Mapping[str, Any] | None,
    failing_node: Mapping[str, Any],
    incidents: Sequence[Mapping[str, Any]],
) -> bool:
    """True when the supervisor must wait for the watchdog instead of proposing a fix.

    The watchdog is active, the failure is a defect in the node's own files, and no outcome is
    recorded yet: no incident for the node with attempts, a withheld repair, or a spent budget.
    """
    active = isinstance(watchdog, Mapping) and bool(watchdog.get("active"))
    own_files = failing_node.get("failure_class") == FAILURE_CLASS_CODE_OR_DEFINITION
    # An incident names the node by its key while a node run lists its uuid; accept either.
    node_names = {failing_node.get("node_id"), failing_node.get("node_key")} - {None}
    outcome_recorded = any(
        incident.get("node_id") in node_names and _incident_outcome_recorded(incident)
        for incident in incidents
    )
    return active and own_files and not outcome_recorded


def collect_evidence(
    run: Mapping[str, Any],
    dag: Mapping[str, Any] | None,
    output: Mapping[str, Any] | None,
    incidents: Sequence[Mapping[str, Any]],
    stall: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the recorded evidence for a failed or stalled run.

    Every string read from run state (failure reasons, node names, outputs, incident text,
    prompt text) sits under a ``quoted_run_state`` key so the classify agent receives it as
    data. Identifiers, enumerations and numbers stay outside it.
    """
    node_types = {
        node.get("id"): node.get("type")
        for node in ((dag or {}).get("dag") or dag or {}).get("nodes", [])
    }
    watchdog = run.get("watchdog")
    failing_nodes: list[dict[str, Any]] = []
    for node_run in run.get("node_runs", []):
        if node_run.get("status") not in ("failed", "cancelled") and not node_run.get(
            "failure_reason"
        ):
            continue
        failure_class, cause = _failure_class(node_run.get("failure_diagnostic"))
        entry = {
            "node_id": node_run.get("node_id"),
            "node_key": node_run.get("short_id"),
            "node_run_id": node_run.get("id"),
            "node_type": _node_type(node_run, node_types),
            "status": node_run.get("status"),
            "failure_class": failure_class,
            "environmental": failure_class in ENVIRONMENTAL_FAILURE_CLASSES,
            "recovery": node_run.get("recovery"),
            "usage_tokens": total_tokens(node_run.get("usage")),
            "quoted_run_state": {
                "node_name": node_run.get("node_name"),
                "failure_reason": node_run.get("failure_reason"),
                "failure_cause": cause,
                "output": node_run.get("output"),
            },
        }
        entry["watchdog_pending"] = decide_watchdog_pending(watchdog, entry, incidents)
        failing_nodes.append(entry)
    environment_class = next(
        (node["failure_class"] for node in failing_nodes if node["environmental"]), None
    )
    return {
        "run_id": run.get("id"),
        "run_status": run.get("status"),
        "binding_profile": run.get("binding_profile"),
        "non_interactive": bool(run.get("non_interactive")),
        "failing_nodes": failing_nodes,
        "environment_evidence": environment_class,
        "watchdog": watchdog,
        "watchdog_pending": any(node["watchdog_pending"] for node in failing_nodes),
        "incidents": [
            {
                "id": incident.get("id"),
                "node_id": incident.get("node_id"),
                "attempts": incident.get("attempts"),
                "budget_consumed": incident.get("budget_consumed"),
                "watchdog_not_attempted": incident.get("watchdog_not_attempted"),
                "quoted_run_state": {
                    "failure_reason": incident.get("failure_reason"),
                    "suggested_fix": incident.get("suggested_fix"),
                },
            }
            for incident in incidents
        ],
        "usage": usage_report(run)["nodes"],
        "stall": (
            {
                "kind": stall.get("kind"),
                "node_id": stall.get("node_id"),
                "quoted_run_state": {
                    "node_name": stall.get("node_name"),
                    "prompt": stall.get("prompt"),
                    "detail": stall.get("detail"),
                },
            }
            if stall
            else None
        ),
        "quoted_run_state": {
            "failure_reason": run.get("failure_reason"),
            "end_message": run.get("end_message"),
            "final_output": (output or {}).get("output"),
        },
    }


# ---------------------------------------------------------------------------
# Reproduction (AC-003, D-6)
# ---------------------------------------------------------------------------


def choose_reproduction(
    failing_node: Mapping[str, Any],
    reference: str,
    target_inputs: Mapping[str, Any],
    *,
    run_binding_profile: str | None,
    has_mock_binding: bool,
) -> dict[str, Any] | None:
    """Pick the zero-spend reproduction command of a product defect, or ``None`` when none exists.

    A script node replays without a model; any node of a run that was already mock-bound replays
    from its recorded or mock route. Otherwise a mock-bound run of the target is the reproduction,
    when the target has a mock binding.
    """
    node_run_id = failing_node.get("node_run_id")
    if node_run_id and (failing_node.get("node_type") == "script" or run_binding_profile == "mock"):
        return {
            "route": "replay",
            "argv": ["artalized", "replay", str(node_run_id), "--wait", "--json"],
        }
    if has_mock_binding:
        return {
            "route": "mock_run",
            "argv": run_command_for_target(
                reference,
                target_inputs,
                binding_profile="mock",
                detach=False,
                non_interactive=True,
            )
            + ["--no-retry"],
        }
    return None


def run_reproduction(plan: Mapping[str, Any], run_command: CommandRunner) -> dict[str, Any]:
    """Run the chosen reproduction exactly once and record command, exit code and spend."""
    result = run_command(list(plan["argv"]))
    tokens: int | None = 0 if plan["route"] == "replay" else None
    combined = f"{result.stdout}\n{result.stderr}"
    match = _RUN_ID_IN_TRIGGER_OUTPUT.search(combined)
    if match is not None:
        status = run_command(["artalized", "runs", "status", match.group(1), "--json"])
        if status.returncode == 0:
            try:
                tokens = total_tokens((json.loads(status.stdout) or {}).get("usage_total")) or 0
            except json.JSONDecodeError:
                tokens = None
    return {
        "route": plan["route"],
        "command": " ".join(plan["argv"]),
        "exit_code": result.returncode,
        "tokens": tokens,
        "tokens_measured": tokens is not None,
        "zero_spend": tokens == 0 if tokens is not None else None,
        "quoted_run_state": {"output_tail": combined.strip()[-2000:]},
    }


def _replay_was_refused(reproduction: Mapping[str, Any] | None) -> bool:
    """True for a replay that exited non-zero: `artalized replay` exits 0 once it ran the node."""
    return (
        reproduction is not None
        and reproduction.get("route") == "replay"
        and reproduction.get("exit_code") != 0
    )


def finalize_classification(
    verdict: Mapping[str, Any],
    reproduction: Mapping[str, Any] | None,
    downgrade_reason: str = "",
) -> dict[str, Any]:
    """The single classification to report, with the reproduction that backs a product defect."""
    classification = verdict.get("classification")
    if classification not in CLASSIFICATIONS:
        classification, downgrade_reason = CLASS_UNCLASSIFIED, "classify_returned_unknown_token"
    if classification == CLASS_PRODUCT and reproduction is None:
        classification = CLASS_UNCLASSIFIED
        downgrade_reason = downgrade_reason or REASON_NO_ZERO_SPEND_REPRODUCTION
    elif classification == CLASS_PRODUCT and _replay_was_refused(reproduction):
        classification = CLASS_UNCLASSIFIED
        downgrade_reason = downgrade_reason or REASON_REPRODUCTION_REFUSED
    return {
        "classification": classification,
        "downgrade_reason": downgrade_reason,
        "reproduction": reproduction,
    }


# ---------------------------------------------------------------------------
# Usage (AC-005)
# ---------------------------------------------------------------------------


def usage_report(run: Mapping[str, Any]) -> dict[str, Any]:
    """Per-node and total tokens from the run ledger.

    A node that did not finish and has no ledger row (killed mid-run) reads
    ``usage not recorded`` and is left out of the total; a finished node that made no model
    call counts as ``0``.
    """
    nodes: list[dict[str, Any]] = []
    excluded: list[str] = []
    total = 0
    for node_run in run.get("node_runs", []):
        tokens = total_tokens(node_run.get("usage"))
        node_id = node_run.get("node_id")
        if tokens is None and node_run.get("status") in _NODE_NOT_COMPLETED_STATUSES:
            nodes.append({"node_id": node_id, "tokens": None, "text": USAGE_NOT_RECORDED})
            excluded.append(node_id)
            continue
        tokens = tokens or 0
        total += tokens
        nodes.append({"node_id": node_id, "tokens": tokens, "text": str(tokens)})
    return {"nodes": nodes, "total_tokens": total, "excluded_nodes": excluded}


def usage_lines(report: Mapping[str, Any]) -> list[str]:
    """The usage report as text, naming any node excluded from the total."""
    lines = [f"{node['node_id']} {node['text']}" for node in report["nodes"]]
    total_line = f"total {report['total_tokens']}"
    if report["excluded_nodes"]:
        total_line += f" (excludes {', '.join(report['excluded_nodes'])}: {USAGE_NOT_RECORDED})"
    return [*lines, total_line]


# ---------------------------------------------------------------------------
# Cleanup (AC-005, D-7)
# ---------------------------------------------------------------------------


def find_run_processes(
    run_id: str, *, proc_root: Path = Path("/proc"), exclude_pids: Sequence[int] = ()
) -> list[dict[str, Any]]:
    """Processes whose environment or command line carries the run id."""
    marker = f"ARTALIZED_RUN_ID={run_id}".encode()
    found: list[dict[str, Any]] = []
    if not proc_root.is_dir():
        return found
    for entry in sorted(proc_root.iterdir()):
        if not entry.name.isdigit() or int(entry.name) in exclude_pids:
            continue
        try:
            environ = (entry / "environ").read_bytes().split(b"\0")
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ")
        except OSError:
            continue
        if marker in environ or run_id.encode() in cmdline:
            found.append(
                {"pid": int(entry.name), "command": cmdline.decode(errors="replace").strip()}
            )
    return found


def _changed_paths(status_lines: Sequence[str]) -> dict[str, str]:
    """Map a porcelain path to its two-letter status."""
    return {line[3:].strip().strip('"'): line[:2] for line in status_lines}


def cleanup_run(
    run_id: str,
    snapshot: Mapping[str, Any],
    *,
    run_command: CommandRunner,
    keep_dir: Path,
    override_files: Sequence[str] = (),
    process_finder: Callable[[str], list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """End a run that is not terminal, restore what it overwrote and report every residue.

    The run is ended only through ``artalized runs cancel`` (the server's run-termination
    path); no process is signalled here. A tracked file the run modified is copied to
    ``keep_dir`` and restored with ``git restore``; anything else left behind (a process, an
    untracked file, a changed override file) is reported, never deleted.
    """
    repo_root = Path(str(snapshot["repo_root"]))
    actions: list[str] = []
    residue: list[str] = []

    run = read_json_command(run_command, ["artalized", "runs", "status", run_id, "--json"])
    if run.get("status") not in TERMINAL_RUN_STATUSES:
        result = run_command(["artalized", "runs", "cancel", run_id])
        actions.append(
            f"cancelled run {run_id} through `artalized runs cancel` (exit {result.returncode})"
        )
        if result.returncode != 0:
            residue.append(
                f"run {run_id} could not be cancelled: {(result.stderr or result.stdout).strip()}"
            )

    finder = process_finder or (lambda target: find_run_processes(target))
    for process in finder(run_id):
        residue.append(f"process {process['pid']} still carries run {run_id}: {process['command']}")

    before = _changed_paths(snapshot.get("status", []))
    after = _changed_paths(git_status_lines(run_command, repo_root))
    for path, state in sorted(after.items()):
        if path in before:
            continue
        if state.strip() == "??":
            residue.append(f"untracked path left by the run: {path}")
            continue
        kept = keep_dir / path
        kept.parent.mkdir(parents=True, exist_ok=True)
        source = repo_root / path
        if source.is_file():
            shutil.copy2(source, kept)
        restored = run_command(["git", "-C", str(repo_root), "restore", "--", path])
        if restored.returncode == 0:
            actions.append(f"restored {path}; the failed copy is kept at {kept}")
        else:
            residue.append(f"could not restore {path}: {restored.stderr.strip()}")

    expected_hashes = snapshot.get("override_hashes", {})
    for path in override_files:
        if file_sha256(Path(path)) != expected_hashes.get(path):
            residue.append(f"override file {path} differs from its pre-run content")

    return {"run_id": run_id, "actions": actions, "residue": residue, "clean": not residue}


def ensure_text(value: Any) -> str:
    """A value as text, JSON-encoding anything structured."""
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True)


def read_inputs(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The node's resolved ``input:`` map from ``$ARTALIZED_INPUT_FILE``."""
    environment = os.environ if environ is None else environ
    input_file = environment.get("ARTALIZED_INPUT_FILE")
    if not input_file:
        return {}
    return json.loads(Path(input_file).read_text(encoding="utf-8"))


def write_outputs(outputs: Mapping[str, Any], environ: Mapping[str, str] | None = None) -> None:
    """Write the node's typed outputs to ``$ARTALIZED_OUTPUT_FILE``; structures become JSON text."""
    environment = os.environ if environ is None else environ
    output_file = environment.get("ARTALIZED_OUTPUT_FILE")
    if not output_file:
        raise SupervisionError("$ARTALIZED_OUTPUT_FILE is not set")
    flattened = {
        key: value if isinstance(value, (bool, int, str)) else ensure_text(value)
        for key, value in outputs.items()
    }
    Path(output_file).write_text(json.dumps(flattened), encoding="utf-8")


def parse_json_input(raw: str, name: str, default: Any) -> Any:
    """A JSON-valued input; blank means ``default``."""
    if not (raw or "").strip():
        return default
    try:
        return json.loads(raw)
    except json.JSONDecodeError as error:
        raise SupervisionError(f"input '{name}' is not valid JSON: {error}") from error


def parse_verdict(raw: str) -> dict[str, Any]:
    """The classifier's verdict object from its final message; blank means no verdict.

    The classify node delivers its final message, so the value is the JSON object either bare or
    inside a fenced block, usually with a sentence around it. The last fenced block wins, then the
    whole text.
    """
    text = (raw or "").strip()
    if not text:
        return {}
    fenced = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", text, flags=re.DOTALL)
    document = parse_json_input(fenced[-1] if fenced else text, "verdict", {})
    if not isinstance(document, dict):
        raise SupervisionError("input 'verdict' is not a JSON object")
    return document


def split_list_input(raw: str) -> list[str]:
    """A comma- or newline-separated list input."""
    return [item.strip() for item in re.split(r"[,\n]", raw or "") if item.strip()]


def run_stage(stage: Callable[[dict[str, str]], dict[str, Any]], name: str) -> int:
    """Run one stage script: read inputs, write outputs, print a refusal and exit non-zero.

    A stage may return ``{"_exit": 1}`` beside its outputs to fail the node after writing them.
    """
    try:
        outputs = stage(read_inputs())
        exit_code = int(outputs.pop("_exit", 0))
        write_outputs(outputs)
    except SupervisionError as error:
        print(f"{name}: {error}", file=sys.stderr)
        return 1
    return exit_code
