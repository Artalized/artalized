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

"""One-shot handler for ``artalized run <name>`` (and its ``ai <name>`` sugar).

Triggers a pipeline by name against the connected Artalized server. The typed
token is resolved against the project workspace's registered pipelines through
the three-tier contract in ``artalized_cli.pipeline_reference`` (REQ-CLI-020):
a project alias declared in ``.artalized/config.json`` wins first, then a
user alias from ``~/.artalized/config.toml``, then a user-owned pipeline, then
a pack-supplied one — with a qualified
``<pack>:<pipeline>`` reference always addressing exactly one pipeline. A bare
name shipped by more than one installed pack is rejected fail-fast naming every
contributor rather than resolved by list order, and a name that is registered
nowhere fails with the available references listed. The resolved reference and
the layer that resolved it are printed at invocation time.

Alias resolution is the focus of REQ-CLI-013; this command is the minimal
invocation surface its alias layer plugs into.

The command runs in one of two modes, resolved per invocation by
``artalized_cli.run_mode`` (built-in attached, then the project config, then the
user config, then ``--detach`` / ``--attach``).

In **attached** mode the command attaches to the triggered run and blocks until
it reaches a terminal state (REQ-CLI-012 AC-003), exiting 0 for ``completed``
and non-zero otherwise. The attachment itself — the run-scope subscription,
node-progress rendering, inline human-input handling, and cooperative
cancellation — lives in ``artalized_cli.run_attach``, shared verbatim with
``artalized runs attach`` so the two cannot drift. Real-time subprocess
stdout/stderr forwarding (REQ-CLI-012 AC-002) is deferred — it depends on
REQ-SERVER-002 AC-008 (server-side subprocess stdout/stderr streaming) which is
not yet implemented.

In **detached** mode the command prints the run id and exits 0 as soon as the
server acknowledges the submission, without attaching. Nothing is abandoned: the
engine executes server-side regardless of whether a client is attached, so the
run proceeds and stays reachable through ``artalized runs attach`` or the UI —
including a run that pauses at a human-input gate. The exit code reports the
*submission*, so it is non-zero only when the submission itself failed. When the
pipeline carries the derived ``interactive`` trait (read from the
``pipeline.scan_inputs`` response fetched before triggering), a detached run
prints a warning naming where the gate must be answered, then proceeds
unchanged — the trait informs, it never blocks.
"""

import asyncio
import sys
from argparse import Namespace
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple, TextIO

from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    RequestCapableClient,
    ServerClient,
)
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.commands.entry_plan_options import (
    ENTRY_PLAN_CODES,
    EntryPlanOptionError,
    build_entry_plan,
    describe_entry_plan,
    print_entry_plan_refusal,
    probe_request_timeout,
    wants_entry_plan,
)
from artalized_cli.config import Config
from artalized_cli.first_use_registration import (
    PendingRegistration,
    add_missing_pipeline,
    confirm_registration,
    default_is_interactive,
    included_pack_of,
    own_pipeline_address,
    packs_for_reference,
    perform_registration,
)
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.pack_permissions import PERMISSIONS_MISSING_CODE, ask_for_permissions
from artalized_cli.pipeline_reference import (
    PipelineReferenceError,
    parse_pipeline_reference,
    pipeline_origin,
    resolve_pipeline,
)
from artalized_cli.project_config import ProjectConfig, ProjectConfigError, load_project_config
from artalized_cli.project_scope import (
    ResolvedProject,
    default_workspace_root,
    list_server_projects,
    locate_project,
    owning_workspace,
    project_pipelines,
    resolve_project_id,
)
from artalized_cli.run_attach import (
    SignalInstaller,
    StdinReader,
    await_terminal_state,
    default_signal_installer,
    default_stdin_readline,
    waited_seconds,
)
from artalized_cli.run_mode import DETACHED, flag_mode_from_args, resolve_run_mode

_LIST_RESPONSE_TYPES: tuple[str, ...] = ("pipelines_list", "error")
_SCAN_INPUTS_RESPONSE_TYPES: tuple[str, ...] = ("pipeline.scan_inputs", "error")
_TRIGGER_RESPONSE_TYPES: tuple[str, ...] = ("pipeline_triggered", "runs.enter_ok", "error")
_PROJECTS_RESPONSE_TYPES: tuple[str, ...] = ("projects_list", "error")


class RunOptionError(ValueError):
    """A one-shot run option the caller typed that cannot be used (REQ-CLI-028)."""


ClientFactory = Callable[[Config], RequestCapableClient]
ProjectConfigLoader = Callable[[], ProjectConfig]
# Loads the project config from the config root the server registered, which the
# walk-up from the caller's cwd cannot find.
RegisteredConfigLoader = Callable[[ResolvedProject], ProjectConfig]


# The whole-registry listing behind a not-found hint is slow under load and
# off the launch path, so it gets a longer wait than a launch round-trip.
_AVAILABLE_LISTING_TIMEOUT_SECONDS: float = 30.0

#: How long the launch lookup (`list_pipelines` for the typed name) may take to answer.
#: A pipeline of a generated pack is read from the pack's current generation, and the
#: first request after the generator's inputs change (a new pack pin, a changed config)
#: waits while the server generates the pack again, which took 15 to 40 s here; the
#: shared 5 s request timeout reported that wait as `server_timeout`.
#: The input scan (`pipeline.scan_inputs`) has the same limit: the server answers it only
#: once it has prepared the pipeline, which takes two to three minutes after a start.
PIPELINE_LOOKUP_TIMEOUT_SECONDS: float = 180.0

#: How long a start waits for the input scan before it says what it is waiting for.
SCAN_NOTICE_DELAY_SECONDS: float = 5.0

#: How long the `trigger_pipeline` request may take to answer. A pipeline that declares a
#: `state_probe` has its entry plan derived (every called pipeline loaded and validated)
#: and its probe run before the server replies, which took 16 to 22 s for
#: a long lifecycle pipeline of an extension pack; the shared 5 s request timeout reported that wait as
#: `server_timeout` while the server went on to create the run. A start that asks for the
#: entry plan waits at least as long as the probe's published limit.
TRIGGER_REQUEST_TIMEOUT_SECONDS: float = 180.0


def trigger_timeout_message(timeout: float) -> str:
    """The error line for a trigger the server did not answer within *timeout* seconds.

    The server keeps working after the client gives up, so the run may exist: a retry
    without looking can start a second one.
    """
    return (
        f"error[server_timeout]: server did not answer the trigger within {timeout:.0f}s; "
        "it may still have created the run, so check `artalized runs list` before "
        "triggering again"
    )


class _PipelineLookupError(Exception):
    """The server answered the pipeline lookup with an error."""


class _UnownedRepository(NamedTuple):
    """A git repository that neither the server nor an in-repo ``.artalized/`` claims."""

    toplevel: Path


class _RunTarget(NamedTuple):
    """Where a run is looked up and triggered.

    ``home_project_id`` is set only when the run falls back to the home project
    (REQ-SERVER-040): outside every registered project and outside any git
    repository. ``workspace_root`` is ``None`` when no project can host the run.
    """

    workspace_root: Path | None
    home_project_id: str | None = None


def _resolve_run_target(
    projects: list[dict] | None,
    workspace_root: Path | None,
    invocation_context: dict,
) -> _RunTarget:
    """Decide between the caller's project and the server's home project.

    Inside a git repository the caller's own workspace root is used unchanged
    and the home project is never considered. Outside git, the decision is made
    against the workspaces the server has registered, not against the nearest
    ``.artalized/``. ``projects`` is ``None`` when the server refused to list
    them; an older server that marks no project ``home`` leaves the caller
    without a target.
    """
    if invocation_context.get("worktree") is not None or projects is None:
        return _RunTarget(workspace_root)
    probe = workspace_root if workspace_root is not None else Path(invocation_context["cwd"])
    if owning_workspace([p.get("workspace_path", "") for p in projects], probe) is not None:
        return _RunTarget(workspace_root)
    home = next((p for p in projects if p.get("home") is True), None)
    if home is None:
        return _RunTarget(None)
    return _RunTarget(Path(home["workspace_path"]), home["id"])


async def _list_workspace_pipelines(
    client: RequestCapableClient,
    workspace_root: Path,
    repo_root: str | None,
    *,
    name: str | None = None,
    timeout: float = PIPELINE_LOOKUP_TIMEOUT_SECONDS,
) -> list[dict]:
    """List the caller workspace's registered pipelines, optionally by ``name``.

    The owning workspace is resolved by longest prefix over the workspaces the
    listing returned (REQ-CLI-018 AC-004).

    Raises:
        _PipelineLookupError: When the server answers with an error.
        TimeoutError: When the server does not answer in time.
    """
    message: dict = {"type": "list_pipelines"}
    if name is not None:
        message["name"] = name
    response = await client.request(
        message,
        expected_types=_LIST_RESPONSE_TYPES,
        timeout=timeout,
    )
    if response.get("type") == "error":
        raise _PipelineLookupError(response.get("message", "failed to list pipelines"))
    pipelines = response.get("pipelines", [])
    owner = owning_workspace(
        [p.get("workspace_path", "") for p in pipelines],
        workspace_root,
        repo_root,
    )
    return project_pipelines(pipelines, owner)


async def _describe_available(
    client: RequestCapableClient,
    workspace_root: Path,
    repo_root: str | None,
) -> str:
    """Best-effort listing of the workspace's pipelines for a not-found error.

    The whole registry is listed only on this error path, so a failure here
    degrades the hint rather than replacing the not-found error.
    """
    try:
        pipelines = await _list_workspace_pipelines(
            client, workspace_root, repo_root, timeout=_AVAILABLE_LISTING_TIMEOUT_SECONDS
        )
    except (_PipelineLookupError, TimeoutError) as exc:
        reason = str(exc) or f"no answer within {_AVAILABLE_LISTING_TIMEOUT_SECONDS:.0f}s"
        return f"(could not be listed: {reason})"
    return _available_references(pipelines)


def _available_references(pipelines: list[dict]) -> str:
    """Render the workspace's pipelines as the unambiguous references to type.

    A pack-supplied pipeline is listed by its qualified ``<pack>:<pipeline>``
    reference — the form that always addresses it — while a user-owned one is
    listed by its bare name. Listing bare names alone would be misleading once
    two packs can ship the same one (REQ-CLI-020 AC-003).
    """
    references = set()
    for pipeline in pipelines:
        name = pipeline.get("name")
        if not name:
            continue
        pack = pipeline_origin(pipeline.get("pipeline_config", "")).pack
        references.add(f"{pack}:{name}" if pack else name)
    return ", ".join(sorted(references)) if references else "(none registered)"


async def _scan_pipeline(
    client: RequestCapableClient,
    pipeline_id: str,
    pipeline_reference: str,
    *,
    warn_on_error: bool,
    stderr: TextIO,
) -> dict | None:
    """Run the pre-trigger ``pipeline.scan_inputs`` round-trip.

    The server answers only once it has prepared the pipeline, so this is also
    where a start waits for a server that was just started. A wait longer than
    ``SCAN_NOTICE_DELAY_SECONDS`` prints one line saying so.

    Returns the response, or ``None`` when the server rejected the scan. A
    rejected scan does not abort the run; ``warn_on_error`` says whether the
    caller uses the scan, and so whether the rejection is worth a warning.

    Raises:
        TimeoutError: When the server does not answer in time.
    """
    notice = asyncio.get_running_loop().call_later(
        SCAN_NOTICE_DELAY_SECONDS,
        lambda: print(
            f"waiting: the server is still preparing pipeline {pipeline_reference!r}",
            file=stderr,
            flush=True,
        ),
    )
    try:
        scan = await client.request(
            {"type": "pipeline.scan_inputs", "pipeline_id": pipeline_id},
            expected_types=_SCAN_INPUTS_RESPONSE_TYPES,
            timeout=PIPELINE_LOOKUP_TIMEOUT_SECONDS,
        )
    finally:
        notice.cancel()
    if scan.get("type") == "error":
        if warn_on_error:
            print(
                f"warning: could not scan pipeline inputs ({scan.get('message', 'scan failed')})",
                file=stderr,
            )
        return None
    return scan


def _free_text_inputs(
    scan: dict | None,
    pipeline_id: str,
    free_text: str,
    *,
    stderr: TextIO,
) -> dict[str, str]:
    """Map trailing free-text onto the pipeline's external text input.

    ``ai commit "extra wording"`` forwards ``extra wording`` as the pipeline's
    free-text wording input (``message_wording`` for commit). The declared
    inputs are scanned so the mapping is generic: the first ``external`` /
    ``text`` descriptor receives the free-text. A pipeline that declares no such
    input simply ignores the free-text (with a note) rather than failing — the
    prior no-input behaviour is preserved (REQ-CLI-018 AC-005).
    """
    if scan is None:
        print(
            "warning: pipeline inputs could not be scanned; the supplied text was ignored",
            file=stderr,
        )
        return {}
    for descriptor in scan.get("descriptors", []):
        if descriptor.get("source") == "external" and descriptor.get("type") == "text":
            return {descriptor["input_id"]: free_text}
    print(
        f"warning: pipeline {pipeline_id!r} declares no free-text input; "
        "the supplied text was ignored",
        file=stderr,
    )
    return {}


def _parse_named_inputs(arguments: list[str]) -> dict[str, str]:
    """Split repeated ``--input key=value`` arguments into a name-to-value map.

    The value keeps everything after the first ``=``, so a value may itself
    contain one. A later repetition of a name replaces an earlier one.
    """
    named: dict[str, str] = {}
    for argument in arguments:
        key, separator, value = argument.partition("=")
        if not separator or not key.strip():
            raise RunOptionError(
                f"--input expects KEY=VALUE with a non-empty KEY, got {argument!r}"
            )
        named[key.strip()] = value
    return named


def _check_timeout(timeout_seconds: int | None) -> None:
    """Refuse a non-positive run-level timeout before any server contact."""
    if timeout_seconds is not None and timeout_seconds < 1:
        raise RunOptionError(
            f"--timeout expects a whole number of seconds, 1 or more, got {timeout_seconds}"
        )


def _undeclared_inputs_error(
    scan: dict | None, pipeline_ref: str, named_inputs: dict[str, str]
) -> tuple[str, int] | None:
    """Check named inputs against the pipeline's declared inputs.

    Returns ``(message, exit_code)`` when the run must not be triggered, or
    ``None`` when every named input is declared. When the declared inputs could
    not be read the check fails closed: a named input is never sent on trust.
    """
    if scan is None:
        return (
            f"error[inputs_unverified]: could not verify the named inputs against "
            f"pipeline {pipeline_ref!r}: its declared inputs could not be read",
            EXIT_OTHER_SERVER,
        )
    declared = [d["input_id"] for d in scan.get("descriptors", []) if d.get("input_id")]
    undeclared = [name for name in named_inputs if name not in declared]
    if not undeclared:
        return None
    declared_text = ", ".join(declared) if declared else "(none)"
    return (
        f"error[undeclared_input]: pipeline {pipeline_ref!r} does not declare "
        f"input(s): {', '.join(undeclared)}; declared inputs: {declared_text}",
        EXIT_INPUT,
    )


def _is_interactive_pipeline(scan: dict | None) -> bool:
    """Read the derived ``interactive`` trait off the scan response.

    The trait set is additive and a client ignores what it does not recognise,
    so an absent ``traits`` map (an older server, or a scan that failed) simply
    reads as not-interactive and the warning is skipped.
    """
    if scan is None:
        return False
    traits = scan.get("traits")
    if not isinstance(traits, dict):
        return False
    return traits.get("interactive") is True


@dataclass(frozen=True)
class EntryRequest:
    """How a `run` starts from existing work: `runs.enter` with a plan, or `fresh` over it."""

    enter: bool = False
    fresh: bool = False
    dry_run: bool = False
    entry_plan: dict | None = None
    from_state: bool = False


def _entry_request(args: Namespace) -> EntryRequest | None:
    """Return the entry request the flags describe, or `None` for a plain trigger.

    Raises:
        RunOptionError: the flags contradict each other.
    """
    fresh = bool(getattr(args, "fresh", False))
    dry_run = bool(getattr(args, "dry_run", False))
    enter = bool(getattr(args, "enter", False)) or wants_entry_plan(args) or dry_run
    if fresh and enter:
        raise RunOptionError(
            "--fresh starts at the first node and cannot be combined with --enter, "
            "--dry-run or the entry-plan options"
        )
    entry = None
    if enter or fresh:
        try:
            plan = build_entry_plan(args) if enter else None
        except EntryPlanOptionError as error:
            raise RunOptionError(str(error)) from error
        entry = EntryRequest(
            enter=enter,
            fresh=fresh,
            dry_run=dry_run,
            entry_plan=plan,
            from_state=bool(getattr(args, "from_state", False)),
        )
    return entry


async def _apply_entry_request(
    client: RequestCapableClient, message: dict, entry: EntryRequest, *, project_id: str
) -> float:
    """Shape *message* for the entry request; return the timeout the probe may need."""
    timeout = TRIGGER_REQUEST_TIMEOUT_SECONDS
    if entry.fresh:
        message["fresh"] = True
    if entry.enter:
        message["type"] = "runs.enter"
        message["project_id"] = project_id
        if entry.entry_plan is not None:
            message["entry_plan"] = entry.entry_plan
        if entry.dry_run:
            message["dry_run"] = True
    if entry.enter or entry.fresh:
        timeout = max(timeout, await probe_request_timeout(client))
    return timeout


def _print_work_exists(response: dict, typed_name: str, stderr: TextIO) -> int:
    """Print what the probe found and the two ways on; the exit is non-zero."""
    print(f"error[work_exists]: {response.get('message', 'work exists')}", file=stderr)
    for node, state in ((response.get("probe_result") or {}).get("nodes") or {}).items():
        print(f"  {node}: {state.get('state')}", file=stderr)
    for contradiction in response.get("contradictions") or []:
        print(f"  contradiction: {contradiction.get('statement', contradiction)}", file=stderr)
    print(f"continue the work:  artalized run {typed_name} --enter", file=stderr)
    print(f"start over:         artalized run {typed_name} --fresh", file=stderr)
    return EXIT_INPUT


async def _trigger_by_name(
    client: RequestCapableClient,
    typed_name: str,
    aliases: dict[str, str],
    workspace_root: Path,
    *,
    run_mode: str,
    free_text: str | None = None,
    named_inputs: dict[str, str] | None = None,
    max_retries: int | None = None,
    timeout_seconds: int | None = None,
    binding_profile: str | None = None,
    non_interactive: bool = False,
    invocation_context: dict | None = None,
    known_project_id: str | None = None,
    entry: EntryRequest | None = None,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int | _UnownedRepository:
    """List pipelines, resolve ``typed_name`` to an id, trigger, and dispatch.

    Resolution runs against the *live* registered pipeline list because that is
    the only place the true installed set — and therefore any cross-pack name
    collision — is known (REQ-CLI-020). Returns the process exit code: a
    list/trigger/subscribe failure, an ambiguous name, or an unknown name
    short-circuits with its own code. In attached mode the call then blocks in
    ``await_terminal_state`` and returns the terminal-state exit code; in
    detached mode it returns 0 the moment the submission is acknowledged, since
    the run's own outcome is by definition not this process's to report.
    """
    reference = aliases.get(typed_name, typed_name)
    repo_root = (invocation_context or {}).get("repo_root")
    try:
        _pack, target_name = parse_pipeline_reference(reference)
        # REQ-PIPELINE-107 bug-013: the lookup is narrowed to the typed
        # pipeline's name server-side; an unscoped list enriches every
        # registered pipeline and outlived the timeout under load.
        named_pipelines = await _list_workspace_pipelines(
            client, workspace_root, repo_root, name=target_name
        )
    except PipelineReferenceError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT
    except _PipelineLookupError as exc:
        print(f"error[list_failed]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print(
            f"error[server_timeout]: the pipeline lookup for {reference!r} "
            f"(list_pipelines) got no answer within {PIPELINE_LOOKUP_TIMEOUT_SECONDS:.0f}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    try:
        resolved = resolve_pipeline(typed_name, named_pipelines, aliases)
    except PipelineReferenceError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT
    if resolved is None:
        project_id = known_project_id or await resolve_project_id(client, workspace_root, repo_root)
        worktree = (invocation_context or {}).get("worktree")
        if (
            project_id is None
            and worktree is not None
            and (
                own_pipeline_address(Path(worktree), reference) is not None
                or included_pack_of(reference) is not None
            )
        ):
            # A clone can hold the project's `.artalized/` although this server never saw it.
            return _UnownedRepository(Path(worktree))
        if project_id and await add_missing_pipeline(
            client, project_id, workspace_root, reference, stdout=stdout, stderr=stderr
        ):
            named_pipelines = await _list_workspace_pipelines(
                client, workspace_root, repo_root, name=target_name
            )
            resolved = resolve_pipeline(typed_name, named_pipelines, aliases)
    if resolved is None:
        print(
            f"error[pipeline_not_found]: pipeline {reference!r} is not "
            f"registered; available pipelines: "
            f"{await _describe_available(client, workspace_root, repo_root)}",
            file=stderr,
        )
        return EXIT_INPUT

    # AC-006: disclose which layer resolved the typed token alongside the
    # canonical reference, so a shadowed or aliased resolution is never silent.
    print(
        f"resolved {typed_name} -> {resolved.canonical_reference} ({resolved.layer_label})",
        file=stdout,
    )

    pipeline_id = resolved.pipeline_id
    trigger_message: dict = {"type": "trigger_pipeline", "pipeline_id": pipeline_id}
    detached = run_mode == DETACHED
    # Every start scans before it triggers, also when nothing uses the answer:
    # the server does not stop a trigger when the client leaves, so waiting for
    # the pipeline's preparation there could still create a run after Ctrl-C.
    # The scan serves the free-text mapping, the named-input check and the
    # derived traits.
    named_inputs = named_inputs or {}
    try:
        scan = await _scan_pipeline(
            client,
            pipeline_id,
            resolved.canonical_reference,
            warn_on_error=bool(free_text or named_inputs or detached),
            stderr=stderr,
        )
    except TimeoutError:
        print(
            f"error[server_timeout]: the input scan of {resolved.canonical_reference!r} "
            f"(pipeline.scan_inputs) got no answer within "
            f"{PIPELINE_LOOKUP_TIMEOUT_SECONDS:.0f}s; no run was created",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    if named_inputs:
        refusal = _undeclared_inputs_error(scan, resolved.canonical_reference, named_inputs)
        if refusal is not None:
            message, exit_code = refusal
            print(message, file=stderr)
            return exit_code
    inputs: dict[str, str] = {}
    if free_text:
        inputs.update(_free_text_inputs(scan, pipeline_id, free_text, stderr=stderr))
    inputs.update(named_inputs)
    if inputs:
        trigger_message["inputs"] = inputs
    # REQ-CLI-028 AC-002: run-level controls travel only when the caller chose
    # them, so an unflagged run keeps the pipeline's retry limit and the server
    # default timeout.
    if max_retries is not None:
        trigger_message["max_retries"] = max_retries
    if timeout_seconds is not None:
        trigger_message["timeout_seconds"] = timeout_seconds
    if binding_profile:
        trigger_message["binding_profile"] = binding_profile
    # REQ-PIPELINE-126 AC-003: sent only when the caller chose it, so an
    # unflagged run is interactive exactly as before.
    if non_interactive:
        trigger_message["non_interactive"] = True
    if detached and _is_interactive_pipeline(scan):
        # Warn only, never block: the caller keeps the decision. A detached
        # interactive run is safe — it pauses server-side at its gate rather
        # than failing — but the human has to be told where to answer it.
        print(
            f"warning: pipeline {resolved.canonical_reference!r} is "
            "interactive; a detached run will pause server-side at its "
            "human-input gate and must be answered in the UI or via "
            "`artalized runs attach <run-id>`",
            file=stderr,
        )
    if invocation_context is not None:
        trigger_message["invocation_context"] = invocation_context
    request_timeout = TRIGGER_REQUEST_TIMEOUT_SECONDS
    if entry is not None:
        request_timeout = await _apply_entry_request(
            client,
            trigger_message,
            entry,
            project_id=known_project_id
            or await resolve_project_id(client, workspace_root, repo_root)
            or "",
        )

    try:
        trigger_response = await client.request(
            trigger_message,
            expected_types=_TRIGGER_RESPONSE_TYPES,
            timeout=request_timeout,
        )
        # A called pack can lack permissions as well, so another pack may be asked for next.
        asked: set[str] = set()
        while (
            trigger_response.get("code") == PERMISSIONS_MISSING_CODE
            and trigger_response["may_allow"]
            and trigger_response["pack"] not in asked
            and await ask_for_permissions(
                client,
                trigger_response["pack"],
                trigger_response["capabilities"],
                stdin_reader=stdin_reader,
                stderr=stderr,
            )
        ):
            asked.add(trigger_response["pack"])
            trigger_response = await client.request(
                trigger_message,
                expected_types=_TRIGGER_RESPONSE_TYPES,
                timeout=request_timeout,
            )
    except TimeoutError:
        print(trigger_timeout_message(request_timeout), file=stderr)
        return EXIT_OTHER_SERVER
    if trigger_response.get("type") == "error":
        code = trigger_response.get("code", "")
        if code == "work_exists":
            return _print_work_exists(trigger_response, typed_name, stderr)
        if code in ENTRY_PLAN_CODES:
            return print_entry_plan_refusal(trigger_response, stderr)
        message = trigger_response.get("message", "trigger failed")
        print(f"error[{code or 'trigger_failed'}]: {message}", file=stderr)
        return EXIT_INPUT if code == "invocation_context_unresolved" else EXIT_OTHER_SERVER

    if trigger_response.get("dry_run"):
        describe_entry_plan(trigger_response, stdout)
        print("dry run: no run created", file=stdout)
        return EXIT_OK
    run_id = trigger_response.get("run_id", "")
    print(f"triggered {resolved.canonical_reference} (run {run_id})", file=stdout)
    describe_entry_plan(trigger_response, stdout)
    # REQ-BUG-030 AC-004: the server's launch notice (a run that reaches mock
    # workflows without the caller having chosen a profile) goes to stderr so
    # it never mixes into the run's own output.
    launch_notice = trigger_response.get("notice")
    if launch_notice:
        print(launch_notice, file=stderr)
    if detached:
        # The engine executes server-side whether or not a client is attached,
        # so returning here abandons nothing: the run proceeds and stays
        # reachable. Exit 0 reports a successful *submission* — the run's own
        # terminal status is not this invocation's outcome.
        print(
            f"run {run_id} detached; re-attach with: artalized runs attach {run_id}",
            file=stdout,
        )
        return EXIT_OK
    # Resolve the project id (for runs.cancel) before blocking. An empty string
    # disarms cancellation rather than failing the run — the SIGINT path simply
    # cannot issue a project-scoped cancel without it.
    project_id = (
        known_project_id or await resolve_project_id(client, workspace_root, repo_root) or ""
    )
    return await await_terminal_state(
        client,
        run_id,
        project_id,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
    )


def _reference_is_valid(project_config: ProjectConfig, name: str, stderr: TextIO) -> bool:
    """Check the typed token's reference grammar, printing the error when it is refused."""
    try:
        parse_pipeline_reference(project_config.alias_target(name) or name)
    except PipelineReferenceError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return False
    return True


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    config: Config,
    project_config: ProjectConfig,
    workspace_root: Path | None,
    invocation_context: dict,
    *,
    registered_config_loader: RegisteredConfigLoader,
    pending_registration: PendingRegistration | None = None,
    home: Path | None = None,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int | _UnownedRepository:
    """Validate the reference grammar, connect, locate the project, dispatch.

    The typed token's *grammar* is checkable without the server, so a malformed
    reference is rejected here before any connection (REQ-CLI-020 AC-001).
    Which pipeline it names — and whether it is ambiguous — needs the live
    registered list, so that resolution happens inside ``_trigger_by_name``.

    The caller's project is the one the connected server registered. Returns
    :class:`_UnownedRepository` for a git repository the server does not know
    and that has no in-repo ``.artalized/``, so the caller can ask about
    registering it without holding the connection open.
    """
    name: str = args.name
    if not _reference_is_valid(project_config, name, stderr):
        return EXIT_INPUT

    # Trailing free-text (e.g. `ai commit "extra wording"`) is joined and later
    # mapped onto the pipeline's external text input (REQ-CLI-018 AC-005).
    free_text = " ".join(getattr(args, "text", []) or []).strip() or None
    # REQ-CLI-028: named inputs, the retry switch and the run-level timeout are
    # checkable without the server, so a malformed one fails before any
    # connection.
    timeout_seconds = getattr(args, "timeout_seconds", None)
    try:
        named_inputs = _parse_named_inputs(getattr(args, "named_inputs", []) or [])
        _check_timeout(timeout_seconds)
    except RunOptionError as exc:
        print(f"error[invalid_option]: {exc}", file=stderr)
        return EXIT_INPUT
    max_retries = 0 if getattr(args, "no_retry", False) else None
    try:
        entry = _entry_request(args)
    except RunOptionError as exc:
        print(f"error[invalid_option]: {exc}", file=stderr)
        return EXIT_INPUT
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(
            f"error[connection_failed]: {reason}; start the server with `artalized-server` "
            "(in another terminal), then re-run; `artalized doctor` shows which URL was tried",
            file=stderr,
        )
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        if pending_registration is not None:
            failure = await perform_registration(
                client, pending_registration, stdout=stdout, stderr=stderr, home=home
            )
            if failure is not None:
                return failure
            workspace_root = pending_registration.toplevel
        projects = await list_server_projects(client)
        resolved = locate_project(
            projects or [], workspace_root, Path.cwd(), invocation_context.get("repo_root")
        )
        if resolved is not None:
            workspace_root = resolved.workspace_root
            if resolved.source == "registration":
                try:
                    project_config = registered_config_loader(resolved)
                except ProjectConfigError as exc:
                    print(f"error[{exc.code}]: {exc}", file=stderr)
                    return EXIT_INPUT
                if not _reference_is_valid(project_config, name, stderr):
                    return EXIT_INPUT
        elif invocation_context.get("worktree") is not None and pending_registration is None:
            if projects is None:
                print("error[list_failed]: the server did not list its projects", file=stderr)
                return EXIT_OTHER_SERVER
            return _UnownedRepository(Path(invocation_context["worktree"]))
        run_mode = resolve_run_mode(
            flag_mode=flag_mode_from_args(
                detach=getattr(args, "detach", False),
                attach=getattr(args, "attach", False),
            ),
            user_default=config.default_run_mode,
            project_default=project_config.default_run_mode,
        )
        target = _resolve_run_target(projects, workspace_root, invocation_context)
        if target.workspace_root is None:
            print(f"error[no_project]: no Artalized project at {Path.cwd()}", file=stderr)
            return EXIT_INPUT
        is_home_fallback = target.home_project_id is not None
        if is_home_fallback:
            # The home run carries no working directory: the server would refuse
            # the caller's cwd, which sits under no registered workspace.
            print(
                f"no project here; running in the home project ({target.workspace_root})",
                file=stdout,
            )
        return await _trigger_by_name(
            client,
            name,
            project_config.user_aliases if is_home_fallback else project_config.effective_aliases,
            target.workspace_root,
            run_mode=run_mode,
            free_text=free_text,
            named_inputs=named_inputs,
            max_retries=max_retries,
            timeout_seconds=timeout_seconds,
            binding_profile=getattr(args, "binding_profile", None),
            non_interactive=bool(getattr(args, "non_interactive", False)),
            invocation_context=None if is_home_fallback else invocation_context,
            known_project_id=target.home_project_id,
            entry=entry,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader,
            signal_installer=signal_installer,
        )
    except NotConnectedError as exc:
        # The socket dropped after `connect()` succeeded — reachable on any
        # round-trip made outside the attach loop's own handlers (the pipeline
        # lookup, the pre-trigger scan, the trigger itself, the project-scope
        # resolution). The per-mode exit-code contract (REQ-CLI-017 AC-007)
        # owes the caller a structured line, never a Python traceback.
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError as exc:
        # The server holds the socket open but never answers a round-trip.
        print(
            f"error[server_timeout]: server did not answer within {waited_seconds(exc):g}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def _consent_to_registration(
    args: Namespace,
    project_config: ProjectConfig,
    toplevel: Path,
    *,
    is_interactive: Callable[[], bool],
    stdin_reader: StdinReader,
    stderr: TextIO,
    home: Path | None,
) -> PendingRegistration | None:
    """Ask whether to register a repository that no project owns (REQ-CLI-029).

    It is registered with ``--register`` or on a prompted ``y`` from a terminal,
    and refused with ``no_project`` otherwise (``None``, error printed). The
    reference grammar was checked before the server was asked.
    """
    packs = packs_for_reference(project_config.alias_target(args.name) or args.name)
    registration_flag = bool(getattr(args, "register", False))
    has_terminal = is_interactive()
    consented = registration_flag or (
        has_terminal
        and confirm_registration(
            toplevel, packs, stdin_reader=stdin_reader, stderr=stderr, home=home
        )
    )
    if not consented:
        reason = (
            "answer y when asked, or re-run with --register"
            if has_terminal
            else "there is no terminal to ask, so re-run with --register"
        )
        print(
            f"error[no_project]: no Artalized project at {Path.cwd()}: {toplevel} is not "
            f"registered with Artalized; {reason} (e.g. `ai --register noop:test`)",
            file=stderr,
        )
        return None
    return PendingRegistration(toplevel, packs)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    project_config_loader: ProjectConfigLoader | None = None,
    registered_config_loader: RegisteredConfigLoader | None = None,
    workspace_root: Path | None = None,
    home: Path | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    stdin_reader: StdinReader | None = None,
    is_interactive: Callable[[], bool] | None = None,
    signal_installer: SignalInstaller | None = None,
) -> int:
    """Synchronous entry point used by ``main()`` and tests.

    The local project config is loaded (and validated) before any connection is
    made, so a configuration error fails fast without touching the server; a
    config root that only the server's registration names is read once the
    server has named it. The ``client_factory``, ``project_config_loader`` and
    ``registered_config_loader`` indirections let tests inject a fake client and
    a fixed project config without monkey-patching.
    The ``stdin_reader`` and ``signal_installer`` seams let tests drive the HITL
    response and the SIGINT/SIGTERM cancellation path deterministically;
    ``is_interactive`` and ``home`` do the same for the first-use registration
    prompt and its external config root (REQ-CLI-029).
    """
    loader = project_config_loader or load_project_config
    try:
        project_config = loader()
    except ProjectConfigError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT

    if workspace_root is None:
        workspace_root = default_workspace_root()

    # Ambient invocation context is attached to every terminal-triggered run so
    # the run acts on the caller's worktree (REQ-CLI-018 AC-002/AC-004).
    invocation_context = gather_invocation_context()

    factory = client_factory or _default_client_factory
    stdin_read = stdin_reader or default_stdin_readline

    def _attempt(pending: PendingRegistration | None) -> int | _UnownedRepository:
        return asyncio.run(
            _orchestrate(
                args,
                factory(config),
                config,
                project_config,
                workspace_root,
                invocation_context,
                registered_config_loader=registered_config_loader
                or (lambda resolved: load_project_config(registered=resolved)),
                pending_registration=pending,
                home=home,
                stdout=stdout,
                stderr=stderr,
                stdin_reader=stdin_read,
                signal_installer=signal_installer or default_signal_installer,
            )
        )

    # REQ-CLI-012 AC-006: a git repository that no project owns cannot scope the
    # name lookup, so it is registered on consent (REQ-CLI-029) or refused with
    # ``no_project``. The prompt runs between two connections, so a slow answer
    # never starves an open socket.
    outcome = _attempt(None)
    if isinstance(outcome, _UnownedRepository):
        pending = _consent_to_registration(
            args,
            project_config,
            outcome.toplevel,
            is_interactive=is_interactive or default_is_interactive,
            stdin_reader=stdin_read,
            stderr=stderr,
            home=home,
        )
        outcome = EXIT_INPUT if pending is None else _attempt(pending)
    # An attempt that carries a registration never asks for another one.
    assert isinstance(outcome, int)
    return outcome
