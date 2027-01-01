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

"""One-shot subcommand handlers for ``artalized pack``.

Granting a sandbox capability to a pack is the operator-facing surface
REQ-SECURITY-004 adds: it narrows the REQ-SECURITY-003 OAuth-session
credential grant from an all-or-nothing engine-process setting to a
per-pack, deny-by-default grant. Mirrors ``artalized_cli.commands.addon``'s
grant/revoke/grants triplet exactly -- shared request builders, a connection
lifecycle owned by the orchestrator, and server-rejection envelopes mapped to
the documented exit-code convention -- but the grant subject is a pack, not an
add-on identity.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path

from artalized_cli.allowlist import format_error_envelope
from artalized_cli.catalog_client import (
    CatalogError,
    CatalogUnreachableError,
    fetch_pack_records,
    parse_pack_spec,
    read_project_catalog_url,
    resolve_catalog_url,
    select_pack_record,
)
from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    RequestCapableClient,
    ServerClient,
)
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config, UserConfigError
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.pack import (
    ADD_RESPONSE_TYPES,
    GRANT_RESPONSE_TYPES,
    LIST_GRANTS_RESPONSE_TYPES,
    PACK_CAPABILITIES,
    REGISTER_RESPONSE_TYPES,
    REVOKE_RESPONSE_TYPES,
    STATUS_RESPONSE_TYPES,
    DependenciesFileError,
    PackGrantEntry,
    build_add_request,
    build_deploy_request,
    build_grant_request,
    build_list_grants_request,
    build_register_request,
    build_revoke_request,
    build_status_request,
    declaration_matches_pin,
    find_declared_pack,
    parse_grants_response,
)
from artalized_cli.pack_permissions import ask_for_permissions, grant_commands
from artalized_cli.pack_release import (
    DeclarationUnreachableError,
    names_declaration,
    read_declaration,
)
from artalized_cli.project_scope import (
    default_workspace_root,
    resolve_project_id,
    resolve_server_project,
)
from artalized_cli.run_attach import StdinReader, default_stdin_readline
from artalized_pipeline.platform_version import installed_platform_version

_NOT_AUTHORIZED_CODE: str = "not_authorized"

# Matches the allowlist/addon surfaces: short enough that an unreachable
# server fails fast, long enough for a healthy localhost server.
_REQUEST_TIMEOUT_SECONDS: float = 5.0

# ``artalized pack add`` still waits for the install reply, which walks every pipeline the
# pack ships. The Flutter client allows 30s for the same response (its WebSocket
# packs API service, `_awaitInstallResult`); match it here rather than raising the
# shared grant/revoke timeout and slowing down their failure detection.
_REGISTER_REQUEST_TIMEOUT_SECONDS: float = 30.0

# Registration is acknowledged by the server and finishes in the background
# (REQ-CLI-038), so the acknowledgement and each status read are ordinary
# round trips; the registration itself has no client-side deadline.
_STATUS_POLL_SECONDS: float = 1.0

# Consecutive unanswered status reads before the follower gives up and points at
# `artalized pack status`; the registration keeps running on the server either way.
_STATUS_FAILURES_BEFORE_GIVING_UP: int = 5


ClientFactory = Callable[[Config], RequestCapableClient]
CatalogFetcher = Callable[[str, str], list[dict]]


@dataclass(frozen=True)
class AddContext:
    """The caller's surroundings ``artalized pack add`` resolves against, injectable for tests.

    ``workspace_root`` is the project workspace the declaration belongs to,
    ``platform_version`` the running platform the newest-compatible rule is
    judged against, ``repo_root`` the main checkout used to map a child
    worktree back to its registered project, and ``catalog_fetcher`` the
    exact-name catalog lookup.
    """

    workspace_root: Path | None
    platform_version: str
    repo_root: str | None = None
    catalog_fetcher: CatalogFetcher = fetch_pack_records


@dataclass(frozen=True)
class AddPlan:
    """A pack chosen for installation, ready to send to the server."""

    name: str
    version: str | None
    origin: dict
    workspace_root: Path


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


def _format_grant_table(entries: list[PackGrantEntry]) -> str:
    if not entries:
        return "no pack sandbox capability grants"
    return _format_rows(
        ("pack", "capability", "granted_at"),
        [(entry.pack or "-", entry.capability, entry.granted_at) for entry in entries],
    )


def _validate_capability(capability: str | None, stderr) -> bool:
    """Reject an unknown capability locally, in the server's error wire format."""
    if capability is None or capability in PACK_CAPABILITIES:
        return True
    valid = "|".join(PACK_CAPABILITIES)
    print(
        f"error[invalid_capability_value]: capability must be one of {valid}, got {capability!r}",
        file=stderr,
    )
    return False


async def cmd_grant(
    client: RequestCapableClient,
    capability: str,
    *,
    pack: str | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``pack_grant_add`` and surface the response."""
    response = await client.request(
        build_grant_request(pack, capability),
        expected_types=GRANT_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    target = f"pack {pack}" if pack else "every pack (unqualified grant)"
    print(f"granted {capability} to {target}", file=stdout)
    return EXIT_OK


async def cmd_revoke(
    client: RequestCapableClient,
    capability: str,
    *,
    pack: str | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``pack_grant_revoke`` and surface the response."""
    response = await client.request(
        build_revoke_request(pack, capability),
        expected_types=REVOKE_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    target = f"pack {pack}" if pack else "the unqualified grant"
    print(f"revoked {capability} from {target}", file=stdout)
    return EXIT_OK


async def cmd_grants(
    client: RequestCapableClient,
    *,
    pack: str | None = None,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``list_pack_grants`` and render the response (table or JSON)."""
    response = await client.request(
        build_list_grants_request(pack),
        expected_types=LIST_GRANTS_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    entries = parse_grants_response(response)
    if as_json:
        payload = {
            "grants": [
                {
                    "pack": entry.pack,
                    "capability": entry.capability,
                    "granted_at": entry.granted_at,
                }
                for entry in entries
            ]
        }
        print(json.dumps(payload), file=stdout)
    else:
        print(_format_grant_table(entries), file=stdout)
    return EXIT_OK


def _print_new_pipelines(status: dict, already_printed: int, stdout) -> int:
    """Print the pipelines registered since the last read; return how many were printed in all."""
    pipelines = status.get("pipelines", [])
    for pipeline in pipelines[already_printed:]:
        print(f"registered {pipeline}", file=stdout)
    return len(pipelines)


def _print_registration_outcome(status: dict, *, stdout, stderr) -> int:
    """Print the closing lines of a finished registration and return its exit code."""
    if status.get("state") == "succeeded":
        print(f"{status.get('pipelines_registered', 0)} pipeline(s) registered", file=stdout)
        for pin in status.get("pinned", []):
            print(f"pinned {pin['pack']}: {pin['previous']} -> {pin['ref']}", file=stdout)
        moved = status.get("moved")
        if moved:
            print(f"checkout moved: {moved['previous']} -> {moved['new']}", file=stdout)
        return EXIT_OK
    if status.get("error"):
        print(f"error[registration_failed]: {status['error']}", file=stderr)
    for pipeline_error in status.get("pipeline_errors", []):
        print(
            f"error[pipeline_registration_failed]: "
            f"{pipeline_error.get('pack')}:{pipeline_error.get('pipeline')}: "
            f"{pipeline_error.get('reason')}",
            file=stderr,
        )
    return EXIT_OTHER_SERVER


async def _read_status(client: RequestCapableClient, registration_id: str) -> dict | None:
    """Read one status, or None when the server did not answer in time."""
    try:
        return await client.request(
            build_status_request(registration_id),
            expected_types=STATUS_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
    except (TimeoutError, NotConnectedError):
        return None


async def _follow_registration(
    client: RequestCapableClient,
    registration_id: str,
    *,
    stdout,
    stderr,
) -> int:
    """Poll a registration's status, printing each pipeline as it registers, until it ends."""
    printed = 0
    unanswered = 0
    while True:
        status = await _read_status(client, registration_id)
        if status is None:
            unanswered += 1
            if unanswered >= _STATUS_FAILURES_BEFORE_GIVING_UP:
                print(
                    f"error[status_unavailable]: the server did not answer; registration "
                    f"{registration_id} may still be running. Read it with: "
                    f"artalized pack status {registration_id}",
                    file=stderr,
                )
                return EXIT_RUNTIME
        elif status.get("type") == "error":
            print(format_error_envelope(status), file=stderr)
            return _server_error_exit_code(status)
        else:
            unanswered = 0
            printed = _print_new_pipelines(status, printed, stdout)
            if status.get("state") != "running":
                return _print_registration_outcome(status, stdout=stdout, stderr=stderr)
        await asyncio.sleep(_STATUS_POLL_SECONDS)


async def _acknowledged_registration(
    client: RequestCapableClient, request: dict, *, stdout, stderr
) -> str | int:
    """Send a registration request; return the registration id, or the exit code on refusal."""
    try:
        response = await client.request(
            request,
            expected_types=REGISTER_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
    except TimeoutError:
        print("error[server_timeout]: the server did not acknowledge the request", file=stderr)
        return EXIT_RUNTIME
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    registration_id = response["registration_id"]
    print(f"registration {registration_id} accepted", file=stdout)
    return registration_id


async def cmd_register(
    client: RequestCapableClient,
    project_id: str,
    packs: list[str],
    *,
    expected_ref: str | None = None,
    wait: bool = True,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``register_pack``, then follow the registration it acknowledges.

    The server registers in the background, so the acknowledgement arrives within
    the request timeout however large the pack is. Unless ``wait`` is off the
    status is followed to its end: each pipeline is printed as it registers, and a
    pipeline that failed validation makes the exit code non-zero (its siblings
    still registered). With ``wait`` off the command exits after the
    acknowledgement and the status stays readable by its id (``artalized pack status``).
    """
    outcome = await _acknowledged_registration(
        client,
        build_register_request(project_id, packs, expected_ref),
        stdout=stdout,
        stderr=stderr,
    )
    if not isinstance(outcome, str):
        return outcome
    if not wait:
        return EXIT_OK
    return await _follow_registration(client, outcome, stdout=stdout, stderr=stderr)


async def cmd_deploy(
    client: RequestCapableClient,
    project_id: str,
    pack: str,
    ref: str,
    *,
    wait: bool = True,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``deploy_pack`` (move the checkout, register, pin) and follow it like a registration.

    Commits and pushes nothing in the workspace repository: the pin PR that
    records the new ref in the tracked declaration is a separate, reviewed step.
    """
    outcome = await _acknowledged_registration(
        client, build_deploy_request(project_id, pack, ref), stdout=stdout, stderr=stderr
    )
    if not isinstance(outcome, str):
        return outcome
    if not wait:
        return EXIT_OK
    return await _follow_registration(client, outcome, stdout=stdout, stderr=stderr)


async def cmd_status(
    client: RequestCapableClient,
    registration_id: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Read a registration's status once: its pipelines so far, and its outcome when it ended."""
    status = await _read_status(client, registration_id)
    if status is None:
        print("error[server_timeout]: the server did not answer", file=stderr)
        return EXIT_RUNTIME
    if status.get("type") == "error":
        print(format_error_envelope(status), file=stderr)
        return _server_error_exit_code(status)
    _print_new_pipelines(status, 0, stdout)
    if status.get("state") == "running":
        print("registration still running", file=stdout)
        return EXIT_OK
    return _print_registration_outcome(status, stdout=stdout, stderr=stderr)


def _describe_pin(origin: dict) -> str:
    if "sha256" in origin:
        return f"sha256:{origin['sha256']}"
    return f"git:{origin.get('ref')}"


def _describe_signature(origin: dict) -> str:
    """Name the signature of a pack that the server installed; it refuses one that does not verify."""
    if "signature" not in origin:
        return "unsigned"
    return f"signature of {origin.get('publisher')} verified"


def _resolve_pack(
    pack_spec: str, workspace_root: Path, config: Config, context: AddContext
) -> tuple[str, str | None, dict]:
    """Return the name, the version if known, and the origin block of the pack to add."""
    if names_declaration(pack_spec):
        entry = read_declaration(pack_spec)
        return entry["name"].strip(), None, entry
    name, version = parse_pack_spec(pack_spec)
    catalog_url = resolve_catalog_url(
        project_url=read_project_catalog_url(workspace_root), user_url=config.catalog_url
    )
    record = select_pack_record(
        context.catalog_fetcher(catalog_url, name), name, version, context.platform_version
    )
    return name, record.get("version"), record["origin"]


def _plan_add(
    args: Namespace,
    config: Config,
    context: AddContext,
    *,
    stdout,
    stderr,
) -> AddPlan | int:
    """Resolve what ``artalized pack add`` would pin, writing nothing and sending the server nothing.

    Returns the :class:`AddPlan` to install, or the exit code when the run ends
    here: a refused lookup, or a pack already pinned at the chosen version
    (reported, with nothing changed).
    """
    if context.workspace_root is None:
        print(f"error[no_project]: no Artalized project at {Path.cwd()}", file=stderr)
        return EXIT_INPUT
    workspace_root = context.workspace_root
    try:
        name, chosen, origin = _resolve_pack(args.pack_spec, workspace_root, config, context)
        declared = find_declared_pack(workspace_root, name)
    except (CatalogUnreachableError, DeclarationUnreachableError) as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_RUNTIME
    except (CatalogError, UserConfigError) as exc:
        print(f"error[{getattr(exc, 'code', 'catalog_error')}]: {exc}", file=stderr)
        return EXIT_INPUT
    except DependenciesFileError as exc:
        print(f"error[dependencies_unreadable]: {exc}", file=stderr)
        return EXIT_INPUT
    shown = f"{name}@{chosen}" if chosen else name
    if declared is not None and declaration_matches_pin(declared, origin):
        print(
            f"{shown} is already pinned in .artalized/dependencies.json "
            f"({_describe_pin(origin)}); nothing changed",
            file=stdout,
        )
        return EXIT_OK
    if declared is not None:
        print(
            f"error[pack_already_declared]: pack {name!r} is already declared in "
            f".artalized/dependencies.json as {json.dumps(declared)}; remove or edit that "
            f"entry before adding {shown}",
            file=stderr,
        )
        return EXIT_INPUT
    return AddPlan(name=name, version=chosen, origin=origin, workspace_root=workspace_root)


async def cmd_add(
    client: RequestCapableClient,
    plan: AddPlan,
    context: AddContext,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
    stdin_reader: StdinReader = default_stdin_readline,
) -> int:
    """Send ``install_third_party_pack`` for the planned catalog record and report the outcome.

    The server writes the pinned entry and installs through its ordinary install
    path, so the manifest, signature, version and capability gates apply as for
    a hand-written entry, and a refused pack is rolled back before the error
    reaches us: ``dependencies.json`` is left as it was.
    """
    project_id = await resolve_project_id(client, plan.workspace_root, context.repo_root)
    if project_id is None:
        print(
            f"error[project_not_registered]: {plan.workspace_root} is not registered as a "
            "project on the server; nothing was written",
            file=stderr,
        )
        return EXIT_INPUT
    response = await client.request(
        build_add_request(project_id, plan.name, plan.origin),
        expected_types=ADD_RESPONSE_TYPES,
        timeout=_REGISTER_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    shown = f"{plan.name}@{plan.version}" if plan.version else plan.name
    print(
        f"added {shown} ({_describe_pin(plan.origin)}, {_describe_signature(plan.origin)}): "
        f"{response.get('pipelines_registered', 0)} pipeline(s) registered",
        file=stdout,
    )
    pipeline_errors = response.get("pipeline_errors", [])
    for pipeline_error in pipeline_errors:
        print(
            f"error[pipeline_registration_failed]: "
            f"{pipeline_error.get('pack')}:{pipeline_error.get('pipeline')}: "
            f"{pipeline_error.get('reason')}",
            file=stderr,
        )
    for state in response.get("pack_permissions", []):
        await _settle_permissions(client, state, stdin_reader=stdin_reader, stderr=stderr)
    return EXIT_OTHER_SERVER if pipeline_errors else EXIT_OK


async def _settle_permissions(
    client: RequestCapableClient, state: dict, *, stdin_reader: StdinReader, stderr
) -> None:
    """Ask for what an installed pack still needs, or name the commands that allow it."""
    pack = state["pack"]
    missing = [entry["capability"] for entry in state["permissions"] if not entry["granted"]]
    if not missing or await ask_for_permissions(
        client, pack, missing, stdin_reader=stdin_reader, stderr=stderr
    ):
        return
    print(f"note: allow what the pack {pack!r} still needs with:", file=stderr)
    for command in grant_commands(pack, missing):
        print(f"  {command}", file=stderr)


async def _add(
    args: Namespace,
    client: RequestCapableClient,
    config: Config,
    context: AddContext,
    *,
    stdout,
    stderr,
) -> int:
    """Locate the caller's project on the server, plan the add, and install it."""
    project = await resolve_server_project(
        client, context.workspace_root, Path.cwd(), context.repo_root
    )
    context = replace(context, workspace_root=project.workspace_root if project else None)
    outcome = await asyncio.to_thread(
        _plan_add, args, config, context, stdout=stdout, stderr=stderr
    )
    if not isinstance(outcome, AddPlan):
        return outcome
    return await cmd_add(client, outcome, context, stdout=stdout, stderr=stderr)


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    *,
    config: Config | None = None,
    add_context: AddContext | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    action = args.action
    if action == "add" and not names_declaration(args.pack_spec):
        try:
            parse_pack_spec(args.pack_spec)
        except CatalogError as exc:
            print(f"error[{exc.code}]: {exc}", file=stderr)
            return EXIT_INPUT
    capability: str | None = getattr(args, "capability", None)
    if not _validate_capability(capability, stderr):
        return EXIT_INPUT
    if action in ("register", "deploy"):
        project_id: str | None = getattr(args, "project", None)
        if not project_id:
            print("error[missing_project]: specify --project <id>", file=stderr)
            return EXIT_INPUT

    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        if action == "grant":
            return await cmd_grant(
                client,
                args.capability,
                pack=getattr(args, "pack", None),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "revoke":
            return await cmd_revoke(
                client,
                args.capability,
                pack=getattr(args, "pack", None),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "grants":
            return await cmd_grants(
                client,
                pack=getattr(args, "pack", None),
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "register":
            return await cmd_register(
                client,
                args.project,
                getattr(args, "pack", None) or [],
                expected_ref=getattr(args, "ref", None),
                wait=not getattr(args, "no_wait", False),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "deploy":
            return await cmd_deploy(
                client,
                args.project,
                args.pack,
                args.ref,
                wait=not getattr(args, "no_wait", False),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "status":
            return await cmd_status(client, args.registration_id, stdout=stdout, stderr=stderr)
        if action == "add":
            return await _add(
                args,
                client,
                config or Config(),
                add_context or _default_add_context(),
                stdout=stdout,
                stderr=stderr,
            )
        # argparse's ``required=True`` on the action subparsers prevents this
        # branch in normal CLI invocation; it is surfaced for callers that
        # bypass argparse and pass an unrecognised action string directly.
        print(f"error[invalid_args]: unknown pack action: {action!r}", file=stderr)
        return EXIT_INPUT
    finally:
        await client.disconnect()


def _default_add_context() -> AddContext:
    return AddContext(
        workspace_root=default_workspace_root(),
        platform_version=installed_platform_version("artalized-cli"),
        repo_root=gather_invocation_context().get("repo_root"),
    )


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    add_context: AddContext | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(
        _orchestrate(
            args, client, config=config, add_context=add_context, stdout=stdout, stderr=stderr
        )
    )
