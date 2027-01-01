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

"""One-shot subcommand handlers for ``artalized addon``.

Admitting an add-on, scoping it, and withdrawing it are the three operations an
operator performs against a running server, so the handlers mirror the allowlist
surface exactly: shared request builders, a connection lifecycle owned by the
orchestrator, and server-rejection envelopes mapped to the documented exit-code
convention.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from typing import Protocol

from artalized_cli.addon import (
    CAPABILITIES,
    CREDENTIAL_REVOKE_RESPONSE_TYPES,
    GLOBAL_SCOPE,
    GRANT_RESPONSE_TYPES,
    LIST_GRANTS_RESPONSE_TYPES,
    LIST_PACK_DEPENDENCIES_RESPONSE_TYPES,
    LIST_RESPONSE_TYPES,
    REGISTER_RESPONSE_TYPES,
    RELEASE_RESPONSE_TYPES,
    REVOKE_RESPONSE_TYPES,
    UNREGISTER_RESPONSE_TYPES,
    AddonEntry,
    GrantEntry,
    build_connection_profile,
    build_credential_revoke_request,
    build_grant_request,
    build_list_grants_request,
    build_list_pack_dependencies_request,
    build_list_request,
    build_register_request,
    build_release_request,
    build_revoke_request,
    build_unregister_request,
    parse_grants_response,
    parse_list_response,
)
from artalized_cli.allowlist import format_error_envelope
from artalized_cli.client import ConnectionStatus, ServerClient
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config

_NOT_AUTHORIZED_CODE: str = "not_authorized"

# Default per-request timeout, matching the allowlist surface: short enough that
# an unreachable server fails fast, long enough for a healthy localhost server.
_REQUEST_TIMEOUT_SECONDS: float = 5.0

# For the requests that end the sessions of an add-on. The server answers them only after
# it has waited up to 5 seconds for a locked database (``_WRITE_TIMEOUT_SECONDS`` in its
# ``auth.py``), possibly behind another write, and up to 10 seconds for a connection to close.
_SESSION_REMOVAL_TIMEOUT_SECONDS: float = 30.0


class _RequestCapableClient(Protocol):
    """Subset of ``ServerClient`` the handlers depend on."""

    @property
    def status(self) -> ConnectionStatus: ...

    @property
    def error_message(self) -> str | None: ...

    async def connect(self, timeout: float = ...) -> None: ...

    async def disconnect(self) -> None: ...

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = ...,
    ) -> dict: ...


ClientFactory = Callable[[Config], _RequestCapableClient]
ConfirmReader = Callable[[], str]
EndpointReader = Callable[[], str]


def _server_error_exit_code(error_msg: dict) -> int:
    if error_msg.get("code") == _NOT_AUTHORIZED_CODE:
        return EXIT_NOT_AUTHORIZED
    return EXIT_OTHER_SERVER


def _format_rows(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) for col in range(len(headers))
    ]

    def _format_row(values: tuple[str, ...]) -> str:
        return "  ".join(value.ljust(widths[col]) for col, value in enumerate(values))

    body = [_format_row(headers), "  ".join("-" * width for width in widths)]
    body.extend(_format_row(row) for row in rows)
    return "\n".join(body)


def _format_publisher_cell(entry: AddonEntry) -> str:
    if entry.publisher_status == "verified":
        return f"{entry.publisher_name} (verified)"
    return "unsigned"


def _format_addon_table(entries: list[AddonEntry]) -> str:
    if not entries:
        return "no add-on identities registered"
    return _format_rows(
        ("identity", "label", "state", "added_at", "publisher"),
        [
            (
                entry.identity,
                entry.label,
                entry.state,
                entry.added_at,
                _format_publisher_cell(entry),
            )
            for entry in entries
        ],
    )


def _format_grant_table(entries: list[GrantEntry], identity: str) -> str:
    if not entries:
        return f"{identity} holds no capability grants"
    return _format_rows(
        ("capability", "scope", "pack", "granted_at"),
        [(entry.capability, entry.scope, entry.pack or "-", entry.granted_at) for entry in entries],
    )


def _format_grant_entry(item: dict) -> str:
    """Render one declared/granted diff entry, naming its pack qualifier when set."""
    base = f"{item['capability']} on {item['scope']}"
    pack = item.get("pack")
    return f"{base} (pack: {pack})" if pack else base


def _format_declared_diff(response: dict) -> list[str]:
    """Render the declared-versus-granted view the server reports.

    Empty when the add-on registered without a manifest -- there is nothing
    declared to diff against.
    """
    if response.get("declared") is None:
        return []
    lines: list[str] = []
    declared_not_granted = response.get("declared_not_granted") or []
    granted_not_declared = response.get("granted_not_declared") or []
    if declared_not_granted:
        entries = ", ".join(_format_grant_entry(item) for item in declared_not_granted)
        lines.append(f"declared but not granted: {entries}")
    if granted_not_declared:
        entries = ", ".join(_format_grant_entry(item) for item in granted_not_declared)
        lines.append(f"granted but not declared: {entries}")
    if not lines:
        lines.append("grants match the declared manifest exactly")
    return lines


def _no_workspace_reason(report: dict) -> str:
    """Explain why a dependency was evaluated against zero workspaces.

    The two causes are distinguishable from the report itself, and telling them
    apart is the difference between sending the operator to add a grant and
    sending them to the project that no longer exists.
    """
    if report.get("unresolved_scopes"):
        return "no workspace evaluated -- its scopes name no registered project"
    if not (report.get("scopes") or []):
        return "no workspace evaluated -- the add-on holds no grant naming one"
    return "no workspace evaluated -- its scopes resolved to no workspace"


def _format_pack_dependency_report(report: dict | None, identity: str) -> str:
    """Render a pack-dependency report as operator-readable lines.

    Each declared dependency gets one line per evaluated workspace naming the
    pack that serves it, or saying plainly that none does. A report over zero
    workspaces says so rather than printing nothing: an empty result there means
    "nothing was checked", not "everything is satisfied".

    Every line is derived from the report rather than assumed. Zero evaluated
    workspaces has two distinct causes -- no grant naming a workspace at all,
    versus grants naming projects that are no longer registered -- and the
    operator is sent to the right one. Unresolved scopes are reported even when
    the manifest declared an empty dependency array, since the server reports
    them deliberately rather than dropping them.
    """
    if report is None:
        return f"{identity} declares no pack dependencies"
    dependencies = report.get("dependencies") or []
    unresolved = report.get("unresolved_scopes") or []
    unresolved_line = (
        f"scopes naming no registered project: {', '.join(unresolved)}" if unresolved else None
    )
    if not dependencies:
        lines = [f"{identity} declares no pack dependencies"]
        if unresolved_line:
            lines.append(unresolved_line)
        return "\n".join(lines)
    workspaces = report.get("workspaces") or []
    names = {workspace["project_id"]: workspace["project_name"] for workspace in workspaces}
    no_workspace_reason = _no_workspace_reason(report)
    lines: list[str] = []
    for dependency in dependencies:
        kind = dependency.get("kind")
        header = dependency["capability"] + (f" ({kind})" if kind else "")
        lines.append(header)
        results = dependency.get("workspaces") or []
        if not results:
            lines.append(f"  {no_workspace_reason}")
            continue
        for result in results:
            project_id = result["project_id"]
            label = names.get(project_id, project_id)
            served_by = result.get("served_by")
            outcome = f"served by pack {served_by}" if served_by else "no installed pack serves it"
            lines.append(f"  {label} ({project_id}): {outcome}")
    if unresolved_line:
        lines.append(unresolved_line)
    return "\n".join(lines)


def _load_manifest_file(path: str, stderr) -> tuple[dict | None, bool]:
    """Read a manifest JSON file, reporting failures in the CLI error format.

    Returns ``(manifest, ok)``; only shape errors the server could never see
    (unreadable file, invalid JSON, non-object top level) are rejected locally,
    everything else is the server's schema validation to perform.
    """
    try:
        with open(path, encoding="utf-8") as handle:
            manifest = json.load(handle)
    except OSError as exc:
        print(f"error[manifest_unreadable]: {path}: {exc.strerror or exc}", file=stderr)
        return None, False
    except json.JSONDecodeError as exc:
        print(f"error[manifest_invalid_json]: {path}: {exc}", file=stderr)
        return None, False
    if not isinstance(manifest, dict):
        print(
            f"error[manifest_invalid_json]: {path}: top level must be a JSON object",
            file=stderr,
        )
        return None, False
    return manifest, True


def _write_profile_file(path: str, profile: dict) -> None:
    """Write a connection profile as JSON, raising ``OSError`` on failure.

    A plain (non-async) function on purpose: the caller is a coroutine, and a
    blocking ``open()`` called directly from async code is flagged by the
    linter -- wrapping it here keeps the blocking I/O out of the coroutine's
    own body.
    """
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(profile))
        handle.write("\n")


async def cmd_register(
    client: _RequestCapableClient,
    identity: str,
    label: str | None,
    manifest: dict | None = None,
    *,
    endpoint: str,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_register`` and surface the response (prose or profile).

    The reply's ``credential`` is surfaced because this is the only moment it
    exists in plaintext: the server stores a digest, so a lost credential is
    replaced by re-registering, never recovered. ``as_json`` renders that same
    once-only moment as a connection profile -- the whole pairing artifact an
    add-on needs -- and suppresses the prose entirely, so a consumer reading
    stdout parses one document and nothing else.

    ``endpoint`` is required rather than defaulted: a profile whose endpoint is
    missing pairs a credential with nothing, so a call site that forgets it is
    an error here, not a silently degraded document downstream.
    """
    response = await client.request(
        build_register_request(identity, label, manifest),
        expected_types=REGISTER_RESPONSE_TYPES,
        timeout=_SESSION_REMOVAL_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    # The registration succeeded either way, so this is a warning rather than a
    # failure -- but it must be said: without it the operator reads the absent
    # report as "this add-on declared no pack dependencies". It goes to stderr
    # so the profile on stdout stays a single parseable document.
    report_error = response.get("pack_dependency_report_error")
    if report_error:
        print(
            f"warning: the pack-dependency check did not run ({report_error}); "
            f"re-run it with `artalized addon pack-dependencies {identity}`",
            file=stderr,
        )
    if as_json:
        print(json.dumps(build_connection_profile(response, endpoint)), file=stdout)
        return EXIT_OK
    print(
        f"registered add-on {response['identity']} ({response['label']}) "
        "with no capabilities; grant one with `artalized addon grant`",
        file=stdout,
    )
    credential = response.get("credential")
    if credential:
        print(
            f"credential (shown once, store it now): {credential}",
            file=stdout,
        )
    return EXIT_OK


async def cmd_credential_revoke(
    client: _RequestCapableClient,
    identity: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_credential_revoke`` and surface the response."""
    response = await client.request(
        build_credential_revoke_request(identity),
        expected_types=CREDENTIAL_REVOKE_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(
        f"revoked the credential of {identity} and ended its credential "
        "sessions; the registration and its grants are intact, and "
        "re-registering issues a fresh credential",
        file=stdout,
    )
    return EXIT_OK


async def cmd_unregister(
    client: _RequestCapableClient,
    identity: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_unregister`` and surface the response."""
    response = await client.request(
        build_unregister_request(identity),
        expected_types=UNREGISTER_RESPONSE_TYPES,
        timeout=_SESSION_REMOVAL_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(
        f"withdrew add-on {identity}, revoked its grants and terminated its "
        "live sessions; it can no longer connect at all until it is "
        "re-registered or released",
        file=stdout,
    )
    return EXIT_OK


async def cmd_release(
    client: _RequestCapableClient,
    identity: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_release`` and surface the response."""
    response = await client.request(
        build_release_request(identity),
        expected_types=RELEASE_RESPONSE_TYPES,
        timeout=_SESSION_REMOVAL_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(
        f"released {identity} from the add-on allowlist; it may now connect as "
        "an ordinary first-party user",
        file=stdout,
    )
    return EXIT_OK


async def cmd_list(
    client: _RequestCapableClient,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``list_addons`` and render the response (table or JSON)."""
    response = await client.request(
        build_list_request(),
        expected_types=LIST_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    entries = parse_list_response(response)
    if as_json:
        print(
            json.dumps(
                [
                    {
                        "identity": entry.identity,
                        "label": entry.label,
                        "added_at": entry.added_at,
                        "withdrawn_at": entry.withdrawn_at,
                        "publisher": {
                            "status": entry.publisher_status,
                            "name": entry.publisher_name,
                        },
                    }
                    for entry in entries
                ]
            ),
            file=stdout,
        )
    else:
        print(_format_addon_table(entries), file=stdout)
    return EXIT_OK


async def cmd_grant(
    client: _RequestCapableClient,
    identity: str,
    capability: str,
    scope: str,
    *,
    pack: str | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_grant_add`` and surface the response."""
    response = await client.request(
        build_grant_request(identity, capability, scope, pack),
        expected_types=GRANT_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    qualifier = f" qualified to pack {pack}" if pack else ""
    print(f"granted {capability} on {scope}{qualifier} to {identity}", file=stdout)
    return EXIT_OK


async def cmd_revoke(
    client: _RequestCapableClient,
    identity: str,
    capability: str | None,
    scope: str | None,
    *,
    pack: str | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``addon_grant_revoke`` and surface the response."""
    response = await client.request(
        build_revoke_request(identity, capability, scope, pack),
        expected_types=REVOKE_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    if capability is None and scope is None:
        print(
            f"revoked all {response['revoked']} grant(s) from {identity}; "
            "it may still connect but can do nothing",
            file=stdout,
        )
    else:
        qualifier = f" qualified to pack {pack}" if pack else ""
        print(f"revoked {capability} on {scope}{qualifier} from {identity}", file=stdout)
    return EXIT_OK


async def cmd_grants(
    client: _RequestCapableClient,
    identity: str,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``list_addon_grants`` and render the response (table or JSON)."""
    response = await client.request(
        build_list_grants_request(identity),
        expected_types=LIST_GRANTS_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    entries = parse_grants_response(response)
    if as_json:
        payload: dict = {
            "grants": [
                {
                    "capability": entry.capability,
                    "scope": entry.scope,
                    "pack": entry.pack,
                    "granted_at": entry.granted_at,
                }
                for entry in entries
            ],
            "declared": response.get("declared"),
            "declared_not_granted": response.get("declared_not_granted", []),
            "granted_not_declared": response.get("granted_not_declared", []),
        }
        print(json.dumps(payload), file=stdout)
    else:
        lines = [_format_grant_table(entries, identity)]
        lines.extend(_format_declared_diff(response))
        print("\n".join(lines), file=stdout)
    return EXIT_OK


async def cmd_pack_dependencies(
    client: _RequestCapableClient,
    identity: str,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``list_addon_pack_dependencies`` and render the report."""
    response = await client.request(
        build_list_pack_dependencies_request(identity),
        expected_types=LIST_PACK_DEPENDENCIES_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    report = response.get("pack_dependency_report")
    if as_json:
        print(json.dumps({"pack_dependency_report": report}), file=stdout)
    else:
        print(_format_pack_dependency_report(report, identity), file=stdout)
    return EXIT_OK


def _format_manifest_capability(entry: dict) -> str:
    """Render one declared manifest capability, tolerant of a malformed entry.

    Used only for the confirmation prompt, which runs *before* the server has
    ever seen (and validated) the manifest -- a missing or misshapen field
    here must render as ``"?"`` rather than raise, leaving the actual
    rejection to the server's own schema validation on ``addon_register``.
    """
    capability = entry.get("capability", "?")
    scope = entry.get("scope", "?")
    pack = entry.get("pack")
    base = f"{capability} on {scope}"
    return f"{base} (pack: {pack})" if pack else base


def _stdin_line() -> str:
    line = sys.stdin.readline()
    return line if line else ""


def _confirm_install(
    manifest: dict,
    identity: str,
    label: str | None,
    *,
    assume_yes: bool,
    stdout,
    stderr,
    confirm_reader: ConfirmReader | None,
) -> bool:
    """Present the manifest's declared capabilities and gather confirmation.

    Reads only the *local* manifest file -- no server request precedes this,
    so a decline (AC-003) never registers anything and never rotates a
    credential. ``--yes`` short-circuits to a positive confirmation; without
    it and without a TTY, the operation refuses rather than blocking forever,
    mirroring ``server.py``'s ``_confirm_restart``.
    """
    display_name = label or manifest.get("name") or identity
    publisher_signature = manifest.get("publisher_signature")
    publisher_id = (
        publisher_signature.get("publisher") if isinstance(publisher_signature, dict) else None
    )
    if publisher_id:
        print(
            f"publisher (claimed, verified by server on install): {publisher_id}",
            file=stdout,
        )
    else:
        print("publisher: unsigned", file=stdout)
    capabilities = manifest.get("capabilities")
    capabilities = capabilities if isinstance(capabilities, list) else []
    if not capabilities:
        print(f"{display_name} ({identity}) declares no capabilities to grant", file=stdout)
        return True
    print(f"{display_name} ({identity}) requests:", file=stdout)
    for entry in capabilities:
        print(f"    {_format_manifest_capability(entry)}", file=stdout)
    if assume_yes:
        return True
    reader = confirm_reader
    if reader is None:
        if not sys.stdin.isatty():
            print(
                "error[confirmation_required]: pass --yes to confirm the grants "
                "in non-interactive contexts",
                file=stderr,
            )
            return False
        reader = _stdin_line
    print("Grant these? [y/N]: ", file=stdout, end="", flush=True)
    answer = reader().strip().lower()
    return answer in ("y", "yes")


def _resolve_endpoint(
    configured_endpoint: str,
    explicit_endpoint: str | None,
    *,
    assume_yes: bool,
    stdout,
    endpoint_reader: EndpointReader | None,
) -> str:
    """Resolve AC-002's endpoint: explicit flag, prompt, or the loopback default.

    ``explicit_endpoint`` (``--endpoint``) always wins. Otherwise, a
    non-interactive caller (``--yes`` or no TTY) gets the configured
    (loopback) ``server_url`` silently -- the safe default AC-002 calls for
    when the add-on is colocated with the server. Only an interactive session
    is asked, and a blank answer there keeps the same default.
    """
    if explicit_endpoint:
        return explicit_endpoint
    if assume_yes:
        return configured_endpoint
    reader = endpoint_reader
    if reader is None:
        if not sys.stdin.isatty():
            return configured_endpoint
        reader = _stdin_line
    print(
        "External endpoint for a non-colocated add-on "
        f"(leave blank for loopback, {configured_endpoint}): ",
        file=stdout,
        end="",
        flush=True,
    )
    typed = reader().strip()
    return typed or configured_endpoint


async def cmd_install(
    client: _RequestCapableClient,
    identity: str,
    manifest: dict,
    *,
    output_path: str,
    configured_endpoint: str,
    explicit_endpoint: str | None = None,
    label: str | None = None,
    assume_yes: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    endpoint_reader: EndpointReader | None = None,
) -> int:
    """Register, confirm, grant, and write the connection profile -- one op.

    AC-005 first: ``list_addons`` is checked before any registration, since
    ``addon_register`` rotates the credential unconditionally on every call
    and this command must never silently re-issue one for an add-on that is
    already active. An active (non-withdrawn) match short-circuits with the
    existing pairing reported and no server mutation at all.

    AC-003 next: the confirmation is rendered purely from the local manifest
    file, so a decline never sends a single request -- registration only
    ever happens after a positive confirmation.
    """
    existing = await client.request(
        build_list_request(),
        expected_types=LIST_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if existing.get("type") == "error":
        print(format_error_envelope(existing), file=stderr)
        return _server_error_exit_code(existing)
    existing_entry = next(
        (entry for entry in parse_list_response(existing) if entry.identity == identity),
        None,
    )
    if existing_entry is not None and existing_entry.withdrawn_at is None:
        grants = await client.request(
            build_list_grants_request(identity),
            expected_types=LIST_GRANTS_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
        if grants.get("type") == "error":
            print(format_error_envelope(grants), file=stderr)
            return _server_error_exit_code(grants)
        print(
            f"{identity} is already registered and active; its credential was "
            "not re-issued. Existing pairing:",
            file=stdout,
        )
        print(_format_grant_table(parse_grants_response(grants), identity), file=stdout)
        return EXIT_OK

    if not _confirm_install(
        manifest,
        identity,
        label,
        assume_yes=assume_yes,
        stdout=stdout,
        stderr=stderr,
        confirm_reader=confirm_reader,
    ):
        print("declined; nothing was changed", file=stdout)
        return EXIT_RUNTIME

    resolved_endpoint = _resolve_endpoint(
        configured_endpoint,
        explicit_endpoint,
        assume_yes=assume_yes,
        stdout=stdout,
        endpoint_reader=endpoint_reader,
    )

    response = await client.request(
        build_register_request(identity, label, manifest),
        expected_types=REGISTER_RESPONSE_TYPES,
        timeout=_SESSION_REMOVAL_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    credential = response.get("credential")

    server_publisher = response.get("publisher") or {"status": "unsigned"}
    if server_publisher.get("status") == "verified":
        print(
            f"publisher: {server_publisher.get('name')} ({server_publisher.get('id')}), "
            "signature verified by the server",
            file=stdout,
        )
    else:
        print("publisher: unsigned", file=stdout)

    capabilities = manifest.get("capabilities")
    capabilities = capabilities if isinstance(capabilities, list) else []
    for entry in capabilities:
        grant_response = await client.request(
            build_grant_request(
                identity, entry.get("capability"), entry.get("scope"), entry.get("pack")
            ),
            expected_types=GRANT_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
        if grant_response.get("type") == "error":
            print(format_error_envelope(grant_response), file=stderr)
            if credential:
                print(
                    f"warning: {identity} is registered with a freshly issued "
                    f"credential that could not be fully granted; store it now: "
                    f"{credential}",
                    file=stderr,
                )
            return _server_error_exit_code(grant_response)

    profile = build_connection_profile(response, resolved_endpoint)
    try:
        _write_profile_file(output_path, profile)
    except OSError as exc:
        print(
            f"error[profile_write_failed]: {output_path}: {exc.strerror or exc}",
            file=stderr,
        )
        if credential:
            print(
                f"warning: {identity} is registered and granted with a freshly "
                f"issued credential that could not be written to a file; store "
                f"it now: {credential}",
                file=stderr,
            )
        return EXIT_RUNTIME

    print(
        f"paired {response['identity']} ({response.get('label') or response['identity']}); "
        f"wrote connection profile to {output_path}",
        file=stdout,
    )
    return EXIT_OK


def _validate_capability(capability: str | None, stderr) -> bool:
    """Reject an unknown capability locally, in the server's error wire format."""
    if capability is None or capability in CAPABILITIES:
        return True
    valid = "|".join(CAPABILITIES)
    print(
        f"error[invalid_capability_value]: capability must be one of {valid}, got {capability!r}",
        file=stderr,
    )
    return False


async def _orchestrate(
    args: Namespace,
    client: _RequestCapableClient,
    *,
    endpoint: str,
    stdout=sys.stdout,
    stderr=sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    endpoint_reader: EndpointReader | None = None,
) -> int:
    """Connect, dispatch to the action handler, disconnect.

    ``endpoint`` is the configured server URL the client connects to, needed by
    the registration profile: the credential and the endpoint it was issued
    from belong in the same artifact. It carries no default for that reason --
    omitting it is a call-site error, never an endpoint-less profile.

    ``confirm_reader`` / ``endpoint_reader`` are injection points for
    ``install``'s two interactive prompts (grant confirmation, external
    endpoint); every other action ignores them.
    """
    action = args.action
    capability: str | None = getattr(args, "capability", None)
    if not _validate_capability(capability, stderr):
        return EXIT_INPUT
    manifest: dict | None = None
    manifest_path: str | None = getattr(args, "manifest", None)
    if manifest_path is not None:
        manifest, ok = _load_manifest_file(manifest_path, stderr)
        if not ok:
            return EXIT_INPUT

    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        if action == "register":
            return await cmd_register(
                client,
                args.identity,
                getattr(args, "label", None),
                manifest,
                as_json=bool(getattr(args, "json", False)),
                endpoint=endpoint,
                stdout=stdout,
                stderr=stderr,
            )
        if action == "install":
            return await cmd_install(
                client,
                args.identity,
                manifest or {},
                output_path=args.output,
                configured_endpoint=endpoint,
                explicit_endpoint=getattr(args, "endpoint", None),
                label=getattr(args, "label", None),
                assume_yes=bool(getattr(args, "yes", False)),
                stdout=stdout,
                stderr=stderr,
                confirm_reader=confirm_reader,
                endpoint_reader=endpoint_reader,
            )
        if action == "credential-revoke":
            return await cmd_credential_revoke(client, args.identity, stdout=stdout, stderr=stderr)
        if action == "unregister":
            return await cmd_unregister(client, args.identity, stdout=stdout, stderr=stderr)
        if action == "release":
            return await cmd_release(client, args.identity, stdout=stdout, stderr=stderr)
        if action == "list":
            return await cmd_list(
                client,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "grant":
            return await cmd_grant(
                client,
                args.identity,
                args.capability,
                getattr(args, "scope", None) or GLOBAL_SCOPE,
                pack=getattr(args, "pack", None),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "revoke":
            return await cmd_revoke(
                client,
                args.identity,
                capability,
                getattr(args, "scope", None),
                pack=getattr(args, "pack", None),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "grants":
            return await cmd_grants(
                client,
                args.identity,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "pack-dependencies":
            return await cmd_pack_dependencies(
                client,
                args.identity,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        # argparse's ``required=True`` on the action subparsers prevents this
        # branch in normal CLI invocation; it is surfaced for callers that
        # bypass argparse and pass an unrecognised action string directly.
        print(f"error[invalid_args]: unknown addon action: {action!r}", file=stderr)
        return EXIT_INPUT
    except TimeoutError:
        print(
            "error[server_timeout]: the server did not answer in time; a requested change may "
            "still have been made, check with `artalized addon list`",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def _default_client_factory(config: Config) -> _RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    endpoint_reader: EndpointReader | None = None,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(
        _orchestrate(
            args,
            client,
            endpoint=config.server_url,
            stdout=stdout,
            stderr=stderr,
            confirm_reader=confirm_reader,
            endpoint_reader=endpoint_reader,
        )
    )
