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

"""Canonical failed-node diagnostic-payload composition (REQ-PIPELINE-072).

A terminally failed node's symptom (id, type, an error string) tells a
diagnosing reader nothing about what the node was supposed to consume or
produce, and a recovery agent asked to synthesize a replacement output has
never seen the contract it is synthesizing against. This module composes
that missing evidence exactly once, from data the engine already has at the
moment of terminal failure -- the node's declared input/output contract
(resolved through the existing node-bundle/contract mechanism, no new
pipeline-node schema key) beside the values the run actually observed, and
the capabilities the node was granted, stated as a fixed boundary.

The payload is composed exactly once, by :func:`compose_failure_diagnostic`,
called from ``engine.py``'s ``_fail_node_terminal`` -- the single funnel
every terminal failure already reaches (arch-009). Every consumer renders
the SAME composed :class:`FailureDiagnostic` instead of re-deriving these
facts independently:

- the Agent Watchdog recovery prompt (:func:`render_recovery_prompt_section`)
- the persisted failure record (``node_runs.failure_diagnostic``, a JSON
  column mirrored between ``pipeline/artalized_pipeline/identity.py`` and
  ``server/artalized_server/run_monitor.py`` per the two-writer convention)
- the UI's failed-node view, and any add-on client reading the same
  ``runs.get`` public API response the first-party UI reads

The declared contract reaches a recovery consumer as evidence, never as an
instruction: :func:`render_recovery_prompt_section` states "declared X,
observed Y" facts and never directs the reader to produce the declared
value -- a recovery output is trusted only once its own ``signal_confidence``
clears the recovery gate (REQ-PIPELINE-060), and phrasing the contract as a
target would invite a schema-valid but fabricated answer.

REQ-PIPELINE-113: the same classifier names every failure's class. Four
environmental classes -- a denied tool permission, a missing assistant login,
an unreachable or unauthenticated git remote, and a sandbox or capability
refusal -- are recognised whatever the node was granted, because no code edit
can repair them; every other failure is ``code_or_definition`` and is still
sent to Agent Watchdog recovery.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from .output_schema import OutputField

__all__ = [
    "ASSISTANT_LOGIN_MISSING_MARKER",
    "CAPABILITY_BOUNDARY_NOTE",
    "ENVIRONMENTAL_FAILURE_CLASSES",
    "FAILURE_CLASS_ASSISTANT_LOGIN_MISSING",
    "FAILURE_CLASS_CODE_OR_DEFINITION",
    "FAILURE_CLASS_GIT_REMOTE_UNAVAILABLE",
    "FAILURE_CLASS_SANDBOX_REFUSAL",
    "FAILURE_CLASS_TOOL_PERMISSION_DENIED",
    "DeclaredField",
    "FailureDiagnostic",
    "compose_failure_diagnostic",
    "render_recovery_prompt_section",
]

# AC-002: the payload states granted capabilities as a boundary the consumer
# (recovery or a human reader) may not alter -- a fixed fact about this
# execution, not a negotiable setting.
CAPABILITY_BOUNDARY_NOTE = (
    "these are the capabilities this node's execution was granted; they are "
    "a fixed boundary for this run and may not be exceeded by recovery"
)

# Written at the start of the message of the pre-spawn refusal that has no way
# to authenticate the assistant. The engine hands only `str(exc)` to
# `compose_failure_diagnostic`, so this stable prefix is what maps that error
# straight to its failure class.
ASSISTANT_LOGIN_MISSING_MARKER = "assistant login missing:"

FAILURE_CLASS_TOOL_PERMISSION_DENIED = "tool_permission_denied"
FAILURE_CLASS_ASSISTANT_LOGIN_MISSING = "assistant_login_missing"
FAILURE_CLASS_GIT_REMOTE_UNAVAILABLE = "git_remote_unavailable"
FAILURE_CLASS_SANDBOX_REFUSAL = "sandbox_refusal"
FAILURE_CLASS_CODE_OR_DEFINITION = "code_or_definition"

# REQ-PIPELINE-113 AC-001: the classes no code edit can repair. A failure in
# any of them ends the node without an Agent Watchdog recovery cycle.
ENVIRONMENTAL_FAILURE_CLASSES = frozenset(
    {
        FAILURE_CLASS_TOOL_PERMISSION_DENIED,
        FAILURE_CLASS_ASSISTANT_LOGIN_MISSING,
        FAILURE_CLASS_GIT_REMOTE_UNAVAILABLE,
        FAILURE_CLASS_SANDBOX_REFUSAL,
    }
)

# AC-002: narrow, structural signatures of an actual environmental failure --
# deliberately NOT a broad "connection refused"/"unauthorized" sweep. A
# userland "connection refused" happens just as often against a live,
# reachable, but non-listening port as it does against a genuinely
# sandboxed-off network stack, so treating it as environmental would
# misclassify an ordinary application-level failure. "Network is
# unreachable" / DNS resolution failure are specific to an actually-absent
# network path (no route, no resolver) -- the sandbox's own deny-by-default
# posture (`sandbox.py`, `runner.py`'s `network=False` default) -- and do not
# occur when a real network stack simply reached an unwilling peer.
_NETWORK_DENIAL_PATTERN = re.compile(
    r"(?i)network is unreachable|temporary failure in name resolution|"
    r"name or service not known|no route to host"
)
_AUTH_DENIAL_PATTERN = re.compile(
    r"(?i)\bnot logged in\b|\bauthentication required\b|\binvalid api key\b|"
    r"\bplease run /login\b|\boauth token has expired\b|"
    r"\binvalid authentication credentials\b|\bauthentication_error\b"
)
# The agent CLI's own refusal text for a tool call its permission mode did not
# allow. The structured `permission_denials` list is preferred; this text form
# covers a denial echoed into the failure output.
_TOOL_PERMISSION_DENIED_PATTERN = re.compile(
    r"(?i)\bhaven't granted it yet\b|\bpermission to use [\w-]+ has been denied\b"
)
# Git's own transport and authentication messages. Anchored on git's `fatal:`
# / `remote:` / ssh prefixes so prose that merely mentions a remote never
# matches (same precision rule as above).
_GIT_REMOTE_PATTERN = re.compile(
    r"(?i)\bfatal: authentication failed for\b|"
    r"\bfatal: could not read (?:username|password) for\b|"
    r"\bfatal: unable to access '[^']+'|"
    r"\bcould not read from remote repository\b|"
    r"\bpermission denied \(publickey|"
    r"\bhost key verification failed\b|"
    r"\bremote: invalid username or password\b"
)
# Sandbox environment-visibility signatures. Both are git's / the shell's own
# structural messages, anchored so prose such as "this is not a git repository
# yet" or "user not found" never matches (same precision rule as above). The
# Python exec form only matches a bare command name (no "/"), so a missing
# data file path is an application failure, not a PATH finding.
_GIT_METADATA_MISSING_PATTERN = re.compile(r"(?i)\bfatal: not a git repository\b")
_COMMAND_NOT_FOUND_PATTERN = re.compile(
    r"(?m)(?:^|\s)(?:/[\w/]*)?(?:ba|da|z)?sh: (?:line )?(?:\d+: )?[\w.+-]+: (?:command )?not found\b"
    r"|zsh: command not found: [\w.+-]+"
    r"|\[Errno 2\] No such file or directory: '[\w.+-]+'"
)
# The shell's own syntax error. When it appears next to "command not found"
# lines the shell is parsing source that is not shell (a script run by the
# wrong interpreter, e.g. Python source fed to `bash -c`), so each word it then
# tries to run as a command is not a missing CLI: that is a code defect the
# watchdog can repair, not a PATH finding.
_SHELL_SYNTAX_ERROR_PATTERN = re.compile(
    r"(?i)\bsyntax error near unexpected token\b|\bsyntax error: unexpected\b"
)
_CAPABILITY_REFUSAL_PATTERN = re.compile(
    r"(?i)\b(?:blocked|denied|refused) by (?:the )?(?:sandbox|capability policy)\b|"
    r"\bnot permitted by (?:the )?sandbox\b|\bcapability [\w:.-]+ (?:was )?not granted\b"
)

# A signature row whose pattern is listed here does not apply when its exclusion
# pattern also matches the failure text.
_SIGNATURE_EXCLUSIONS: dict[re.Pattern[str], re.Pattern[str]] = {
    _COMMAND_NOT_FOUND_PATTERN: _SHELL_SYNTAX_ERROR_PATTERN,
}

# Ordered (class, pattern, cause) rows. The first match wins, so the more
# specific git transport row precedes the generic login and network rows.
_ENVIRONMENTAL_SIGNATURES: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        FAILURE_CLASS_ASSISTANT_LOGIN_MISSING,
        re.compile(re.escape(ASSISTANT_LOGIN_MISSING_MARKER)),
        "no way to authenticate the assistant reached the node: neither the "
        "oauth_session pack capability grant (with the sandbox.grant_oauth_session "
        "engine setting not denied) nor an authenticating environment variable is in place "
        "-- grant the session or provide a credential; no code edit can repair it",
    ),
    (
        FAILURE_CLASS_TOOL_PERMISSION_DENIED,
        _TOOL_PERMISSION_DENIED_PATTERN,
        "the agent's permission mode denied a tool call the node needed -- "
        "grant the tool to the node; no code edit can repair a denied permission",
    ),
    (
        FAILURE_CLASS_GIT_REMOTE_UNAVAILABLE,
        _GIT_REMOTE_PATTERN,
        "a git remote is unreachable or rejected the node's authentication -- "
        "fix the remote or its credentials; no code edit can repair it",
    ),
    (
        FAILURE_CLASS_ASSISTANT_LOGIN_MISSING,
        _AUTH_DENIAL_PATTERN,
        "the assistant has no valid login (the OAuth session is missing or "
        "expired) and the failure text carries an authentication-denial "
        "signature -- log the assistant in again",
    ),
    (
        FAILURE_CLASS_SANDBOX_REFUSAL,
        _NETWORK_DENIAL_PATTERN,
        "the node has no network path (no route / DNS resolution failure) "
        "rather than an application-level error -- the sandbox or host "
        "network refused it, whatever the node was granted",
    ),
    (
        FAILURE_CLASS_SANDBOX_REFUSAL,
        _GIT_METADATA_MISSING_PATTERN,
        "the node's workspace has no usable git metadata visible inside the "
        "sandbox ('not a git repository') -- typically a git worktree whose "
        "gitdir lies outside the sandboxed workspace; expose the gitdir to "
        "the sandbox or run from a non-worktree checkout",
    ),
    (
        FAILURE_CLASS_SANDBOX_REFUSAL,
        _COMMAND_NOT_FOUND_PATTERN,
        "a command the node invoked was not found on its sandboxed PATH "
        "('command not found') -- the CLI is not installed or not visible "
        "inside the sandbox; make it available on the sandboxed PATH",
    ),
    (
        FAILURE_CLASS_SANDBOX_REFUSAL,
        _CAPABILITY_REFUSAL_PATTERN,
        "the sandbox or capability policy refused an operation the node "
        "attempted -- extend the node's grants or its sandbox policy",
    ),
)


@dataclass(frozen=True)
class DeclaredField:
    """One declared contract field paired with what the run actually observed.

    ``observed`` is the value the run supplied (for an input) or produced
    (for an output); ``supplied`` distinguishes "observed an empty string"
    from "nothing was observed at all" -- both are legitimate outcomes a
    diagnosing reader must be able to tell apart.
    """

    name: str
    type: str
    required: bool
    observed: str | None
    supplied: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "type": self.type,
            "required": self.required,
            "observed": self.observed,
            "supplied": self.supplied,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> "DeclaredField":
        return cls(
            name=str(data["name"]),
            type=str(data["type"]),
            required=bool(data["required"]),
            observed=(None if data.get("observed") is None else str(data["observed"])),
            supplied=bool(data["supplied"]),
        )


@dataclass(frozen=True)
class FailureDiagnostic:
    """The composed failed-node diagnostic payload (REQ-PIPELINE-072).

    ``configuration_finding`` (AC-002) marks a failure attributable to a
    capability the node was never granted, or to the sandbox hiding part of
    its environment (git metadata, a CLI on PATH) -- when set, the caller must
    report it rather than attempt Agent Watchdog recovery, since no
    recovery strategy can repair a missing grant.

    ``failure_class`` (REQ-PIPELINE-113) names the failure's class: one of the
    environmental classes (for which ``configuration_finding`` is always true)
    or ``code_or_definition``. ``configuration_finding_detail`` carries the
    cause for an environmental class.
    """

    node_id: str
    node_type: str | None
    declared_inputs: tuple[DeclaredField, ...] = field(default_factory=tuple)
    declared_outputs: tuple[DeclaredField, ...] = field(default_factory=tuple)
    granted_capabilities: tuple[str, ...] = field(default_factory=tuple)
    configuration_finding: bool = False
    configuration_finding_detail: str | None = None
    failure_class: str = FAILURE_CLASS_CODE_OR_DEFINITION
    exit_code: int | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "node_id": self.node_id,
            "node_type": self.node_type,
            "declared_inputs": [f.to_dict() for f in self.declared_inputs],
            "declared_outputs": [f.to_dict() for f in self.declared_outputs],
            "granted_capabilities": list(self.granted_capabilities),
            "capability_boundary_note": CAPABILITY_BOUNDARY_NOTE,
            "configuration_finding": self.configuration_finding,
            "configuration_finding_detail": self.configuration_finding_detail,
            "failure_class": self.failure_class,
        }
        if self.exit_code is not None:
            payload["exit_code"] = self.exit_code
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> "FailureDiagnostic":
        configuration_finding = bool(data.get("configuration_finding", False))
        exit_code = data.get("exit_code")
        # A payload persisted before REQ-PIPELINE-113 carries no class: a
        # configuration finding there was a sandbox or grant refusal.
        default_class = (
            FAILURE_CLASS_SANDBOX_REFUSAL
            if configuration_finding
            else FAILURE_CLASS_CODE_OR_DEFINITION
        )
        return cls(
            node_id=str(data["node_id"]),
            node_type=(None if data.get("node_type") is None else str(data["node_type"])),
            declared_inputs=tuple(
                DeclaredField.from_dict(item) for item in data.get("declared_inputs", [])
            ),
            declared_outputs=tuple(
                DeclaredField.from_dict(item) for item in data.get("declared_outputs", [])
            ),
            granted_capabilities=tuple(data.get("granted_capabilities", [])),
            configuration_finding=configuration_finding,
            configuration_finding_detail=(
                None
                if data.get("configuration_finding_detail") is None
                else str(data["configuration_finding_detail"])
            ),
            failure_class=str(data.get("failure_class") or default_class),
            exit_code=exit_code if isinstance(exit_code, int) else None,
        )


def _denied_tool_names(permission_denials: Sequence[Mapping[str, object]]) -> str:
    """Name the denied tools, with the target path when the denial carries one."""
    names: list[str] = []
    for denial in permission_denials:
        tool_name = str(denial.get("tool_name") or "tool")
        tool_input = denial.get("tool_input")
        target = (
            tool_input.get("file_path") or tool_input.get("command")
            if isinstance(tool_input, Mapping)
            else None
        )
        names.append(f"{tool_name} {target}" if target else tool_name)
    return ", ".join(names)


def _classify_failure(
    failure_text: str, permission_denials: Sequence[Mapping[str, object]]
) -> tuple[str, str | None]:
    """Classify a failure into a named class and, for an environmental one, its cause.

    The agent result's structured ``permission_denials`` decide first: the
    failure text of a denied write usually never mentions the denial (the node
    fails later on a missing output), and prose varies between agent CLI
    versions. Otherwise the first matching structural signature wins.

    Deliberately narrow (see the module-level pattern comments): only a
    structural signature counts, never a generic error string, so an ordinary
    application-level failure that merely mentions "network" or "auth" in its
    own prose is ``code_or_definition`` and stays a candidate for recovery.
    None of the environmental classes depends on the node's grants.
    """
    if permission_denials:
        return (
            FAILURE_CLASS_TOOL_PERMISSION_DENIED,
            "the agent's permission mode denied "
            + _denied_tool_names(permission_denials)
            + " -- grant the tool to the node; no code edit can repair a denied permission",
        )
    for failure_class, pattern, cause in _ENVIRONMENTAL_SIGNATURES:
        exclusion = _SIGNATURE_EXCLUSIONS.get(pattern)
        if pattern.search(failure_text) and not (exclusion and exclusion.search(failure_text)):
            return failure_class, cause
    return FAILURE_CLASS_CODE_OR_DEFINITION, None


def _declared_fields(
    schema: Mapping[str, OutputField], observed: Mapping[str, str]
) -> tuple[DeclaredField, ...]:
    return tuple(
        DeclaredField(
            name=name,
            type=spec.type,
            required=spec.required,
            observed=observed.get(name),
            supplied=name in observed,
        )
        for name, spec in sorted(schema.items())
    )


def compose_failure_diagnostic(
    *,
    node_id: str,
    node_type: str | None,
    input_schema: Mapping[str, OutputField],
    received_inputs: Mapping[str, str],
    output_schema: Mapping[str, OutputField],
    observed_outputs: Mapping[str, str],
    granted_capabilities: Sequence[str],
    failure_text: str,
    permission_denials: Sequence[Mapping[str, object]] = (),
    exit_code: int | None = None,
) -> FailureDiagnostic:
    """Compose the one canonical failed-node diagnostic payload.

    Args:
        node_id: The failed node's storage key.
        node_type: The node's declared type (e.g. ``"agent"``, ``"script"``).
        input_schema: The node's declared input contract (empty when the
            node declares no typed input contract).
        received_inputs: The values the run actually supplied, keyed by
            declared field name (from the run-scoped variable store).
        output_schema: The node's declared output contract.
        observed_outputs: The values the run actually produced, keyed by
            declared field name.
        granted_capabilities: The capability names granted to this node's
            execution (e.g. ``("network",)``), a fixed boundary (AC-002).
        failure_text: The raw failure text (reason plus any captured detail)
            used only to classify the failure -- never persisted
            verbatim on the payload itself, which already carries the
            structured facts a reader needs.
        permission_denials: The agent result's structured ``permission_denials``
            for the failed invocation (REQ-PIPELINE-113); empty when the node
            is not an agent or nothing was denied.
        exit_code: The failed process's exit code when the node was a script or
            agent process that exited non-zero, otherwise ``None``.

    Returns:
        The composed :class:`FailureDiagnostic`.
    """
    failure_class, cause = _classify_failure(failure_text, permission_denials)
    configuration_finding = failure_class in ENVIRONMENTAL_FAILURE_CLASSES
    return FailureDiagnostic(
        node_id=node_id,
        node_type=node_type,
        declared_inputs=_declared_fields(input_schema, received_inputs),
        declared_outputs=_declared_fields(output_schema, observed_outputs),
        granted_capabilities=tuple(granted_capabilities),
        configuration_finding=configuration_finding,
        configuration_finding_detail=cause,
        failure_class=failure_class,
        exit_code=exit_code,
    )


def _render_declared_fields(
    label: str, fields: tuple[DeclaredField, ...], absent_word: str
) -> list[str]:
    if not fields:
        return [f"Declared {label}: none declared for this node."]
    lines = [f"Declared {label}:"]
    for declared_field in fields:
        observed = declared_field.observed if declared_field.supplied else f"({absent_word})"
        required = ", required" if declared_field.required else ""
        lines.append(
            f"  - {declared_field.name} ({declared_field.type}{required}): "
            f"declared; observed={observed!r}"
        )
    return lines


def render_recovery_prompt_section(diagnostic: FailureDiagnostic) -> str:
    """Render the evidence-only text block for the Agent Watchdog prompt.

    States only "declared X, observed Y" facts -- never a directive to
    produce the declared value (AC-004). A recovery output's trust
    mechanism is its own ``signal_confidence`` score clearing the recovery
    gate, not agreement with the declared schema.
    """
    lines = [
        "Declared-contract evidence for this node (facts only, not "
        "instructions -- state what was declared and what was actually "
        "observed; do not assume the declared shape is what must be produced):",
        *_render_declared_fields("inputs", diagnostic.declared_inputs, "not supplied"),
        *_render_declared_fields("outputs", diagnostic.declared_outputs, "not produced"),
    ]
    if diagnostic.granted_capabilities:
        lines.append(
            "Granted capabilities: "
            + ", ".join(diagnostic.granted_capabilities)
            + f" -- {CAPABILITY_BOUNDARY_NOTE}"
        )
    else:
        lines.append(f"Granted capabilities: none -- {CAPABILITY_BOUNDARY_NOTE}")
    if diagnostic.configuration_finding:
        lines.append(
            f"Configuration finding ({diagnostic.failure_class}): "
            + (diagnostic.configuration_finding_detail or "")
            + " -- this is a configuration issue to report, not a value to "
            "repair or synthesize around."
        )
    return "\n".join(lines)
