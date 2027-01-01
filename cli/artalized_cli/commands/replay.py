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

"""One-shot handler for ``artalized replay`` (REQ-PIPELINE-108 AC-004).

``replay <node_run_id>`` re-runs one recorded node execution through the public
``node_history.replay`` message, optionally with a patch overlay read from local files;
``--wait`` blocks on the replay run and then prints the stored comparison. ``replay show
<comparison_id>`` prints a stored comparison via ``node_history.replay_comparison.get``: a
sampled comparison as a per-side distribution table, a deterministic one as the unified diff, both
with the fidelity table. The command is a thin client: the server owns the sample-count default
and maximum, so nothing is clamped or defaulted here. ``--json`` prints the server message
verbatim so the CLI and add-ons consume the identical payload.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from pathlib import Path
from typing import TextIO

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
from artalized_cli.commands.analytics_format import cell, format_table
from artalized_cli.config import Config
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_scope import probe_workspace_root, resolve_project_id
from artalized_cli.run_attach import (
    REQUEST_TIMEOUT_SECONDS,
    SignalInstaller,
    StdinReader,
    await_terminal_state,
    default_signal_installer,
    default_stdin_readline,
)

ClientFactory = Callable[[Config], RequestCapableClient]

SHOW_KEYWORD = "show"

# Server error codes that refuse or reject the request itself (the user can act on them).
REFUSAL_CODES: frozenset[str] = frozenset(
    {
        "invalid_input",
        "invalid_request",
        "not_found",
        "node_not_replayable",
        "no_replay_snapshot",
        "snapshot_pruned",
        "structural_node",
        "source_not_terminal",
        "external_without_recorded_responses",
        "workspace_diff_not_applicable",
        "workspace_commit_unavailable",
        "patch_not_applicable",
    }
)

_DISTRIBUTION_SIDES = (("a", "A (installed)"), ("b", "B (patched)"))


class UsageError(Exception):
    """A flag combination or patch file the command cannot turn into a request."""


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def _read_patch_file(path_text: str, flag: str) -> str:
    try:
        return Path(path_text).read_text(encoding="utf-8")
    except OSError as exc:
        raise UsageError(f"{flag}: cannot read {path_text}: {exc.strerror or exc}") from exc


def build_patch(args: Namespace) -> dict | None:
    """Read the local patch files into the patch object, or ``None`` when no patch was given."""
    patch: dict = {}
    if getattr(args, "patch_prompt", None):
        patch["prompt"] = _read_patch_file(args.patch_prompt, "--patch-prompt")
    assets: dict[str, str] = {}
    for spec in getattr(args, "patch_asset", None) or []:
        pack_path, separator, file_path = spec.partition("=")
        if not separator or not pack_path or not file_path:
            raise UsageError(f"--patch-asset expects PATH=FILE, got '{spec}'")
        assets[pack_path] = _read_patch_file(file_path, "--patch-asset")
    if assets:
        patch["assets"] = assets
    return patch or None


def build_replay_request(args: Namespace, project_id: str) -> dict:
    request: dict = {
        "type": "node_history.replay",
        "project_id": project_id,
        "node_run_id": args.target[0],
    }
    if getattr(args, "samples", None) is not None:
        request["samples"] = args.samples
    patch = build_patch(args)
    if patch is not None:
        request["patch"] = patch
    return request


def _stat_cell(stat: dict | None) -> str:
    if not stat:
        return "-"
    return "/".join(cell(stat.get(key)) for key in ("min", "median", "p95", "max"))


def _outcomes_cell(outcomes: dict | None) -> str:
    if not outcomes:
        return "-"
    return ", ".join(f"{name}={count}" for name, count in sorted(outcomes.items()))


def _fidelity_lines(fidelity: dict | None) -> list[str]:
    if not fidelity:
        return []
    rows = [
        (part, cell((entry or {}).get("status")), cell((entry or {}).get("detail")))
        for part, entry in fidelity.items()
    ]
    return ["fidelity:", *format_table(("part", "status", "detail"), rows)]


def _distribution_lines(distribution: dict) -> list[str]:
    rows = []
    for side, label in _DISTRIBUTION_SIDES:
        entry = distribution.get(side) or {}
        rows.append(
            (
                label,
                cell(entry.get("sample_count")),
                _stat_cell(entry.get("total_tokens")),
                _stat_cell(entry.get("duration_seconds")),
                _outcomes_cell(entry.get("outcomes")),
            )
        )
    header = ("side", "N", "tokens min/median/p95/max", "duration_s min/median/p95/max", "outcomes")
    return format_table(header, rows)


def comparison_lines(response: dict) -> list[str]:
    """Render one stored comparison: header, distribution or diff, then fidelity."""
    lines = [
        f"comparison: {cell(response.get('id'))}",
        f"replay_run: {cell(response.get('replay_run_id'))}",
        f"source_node_run: {cell(response.get('source_node_run_id'))}",
        f"identity: {cell(response.get('node_identity'))}",
        f"status: {cell(response.get('status'))}",
        f"dispatch_class: {cell(response.get('dispatch_class'))}",
        f"samples_per_side: {cell(response.get('samples_per_side'))}",
        f"definition_hash_a: {cell(response.get('definition_hash_a'))}",
        f"definition_hash_b: {cell(response.get('definition_hash_b'))}",
    ]
    if response.get("refusal_reason"):
        lines.append(f"refusal_reason: {response['refusal_reason']}")
    if response.get("distribution"):
        lines.extend(_distribution_lines(response["distribution"]))
    elif response.get("output_diff") is not None:
        lines.append("output diff (A against B):")
        lines.append(response["output_diff"] or "(outputs are identical)")
    lines.extend(_fidelity_lines(response.get("fidelity")))
    return lines


def comparison_list_lines(comparisons: list[dict]) -> list[str]:
    """Render the stored comparisons ``node_history.compare`` lists beside its aggregates."""
    if not comparisons:
        return []
    header = ("comparison", "status", "class", "N", "definition_hash_a", "definition_hash_b")
    rows = [
        (
            cell(entry.get("id")),
            cell(entry.get("status")),
            cell(entry.get("dispatch_class")),
            cell(entry.get("samples_per_side")),
            cell(entry.get("definition_hash_a")),
            cell(entry.get("definition_hash_b")),
        )
        for entry in comparisons
    ]
    return ["replay comparisons:", *format_table(header, rows)]


def _launch_lines(response: dict) -> list[str]:
    return [
        f"replay_run: {cell(response.get('replay_run_id'))}",
        f"comparison: {cell(response.get('comparison_id'))}",
        f"samples_per_side: {cell(response.get('samples_per_side'))}",
        f"dispatch_class: {cell(response.get('dispatch_class'))}",
        f"definition_hash_a: {cell(response.get('definition_hash_a'))}",
        f"definition_hash_b: {cell(response.get('definition_hash_b'))}",
    ]


def _error_exit(response: dict, stderr: TextIO) -> int:
    code = response.get("code", "") or "request_failed"
    message = response.get("message", "request failed")
    field = f" (field: {response['field']})" if response.get("field") else ""
    print(f"error[{code}]: {message}{field}", file=stderr)
    return EXIT_INPUT if code in REFUSAL_CODES else EXIT_OTHER_SERVER


def _print_response(
    response: dict, render: Callable[[dict], list[str]], *, as_json: bool, stdout: TextIO
) -> None:
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
        return
    for line in render(response):
        print(line, file=stdout)


async def _fetch_comparison(
    client: RequestCapableClient, project_id: str, comparison_id: str
) -> dict:
    return await client.request(
        {
            "type": "node_history.replay_comparison.get",
            "project_id": project_id,
            "comparison_id": comparison_id,
        },
        expected_types=("node_history_replay_comparison", "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )


async def _show(
    client: RequestCapableClient,
    args: Namespace,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    response = await _fetch_comparison(client, project_id, args.target[1])
    if response.get("type") == "error":
        return _error_exit(response, stderr)
    _print_response(response, comparison_lines, as_json=args.json, stdout=stdout)
    return EXIT_OK


async def _launch(
    client: RequestCapableClient,
    args: Namespace,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    request = build_replay_request(args, project_id)
    response = await client.request(
        request,
        expected_types=("node_history_replay", "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        return _error_exit(response, stderr)
    if not args.wait:
        _print_response(response, _launch_lines, as_json=args.json, stdout=stdout)
        return EXIT_OK
    if not args.json:
        for line in _launch_lines(response):
            print(line, file=stdout)
    exit_code = await await_terminal_state(
        client,
        response["replay_run_id"],
        project_id,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
    )
    comparison = await _fetch_comparison(client, project_id, response["comparison_id"])
    if comparison.get("type") == "error":
        return _error_exit(comparison, stderr)
    _print_response(comparison, comparison_lines, as_json=args.json, stdout=stdout)
    return exit_code


def _usage_error(args: Namespace) -> str | None:
    """Describe a flag combination the verb does not accept, or ``None`` when valid."""
    targets = list(args.target)
    if targets[0] == SHOW_KEYWORD:
        if len(targets) != 2:
            return "expected 'show <comparison_id>'"
        launch_flags = (args.samples, args.patch_prompt, args.patch_asset, args.wait or None)
        if any(flag is not None for flag in launch_flags):
            return (
                "--samples, --patch-prompt, --patch-asset and --wait apply to a launch, not 'show'"
            )
        return None
    if len(targets) != 1:
        return "expected '<node_run_id>' or 'show <comparison_id>'"
    return None


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    workspace_root: Path,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    usage_error = _usage_error(args)
    if usage_error is not None:
        print(f"error[usage]: {usage_error}", file=stderr)
        return EXIT_INPUT

    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        repo_root = gather_invocation_context().get("repo_root")
        project_id = await resolve_project_id(client, workspace_root, repo_root)
        if project_id is None:
            print(
                "error[no_project]: the current workspace is not registered "
                "with the server, so a node execution cannot be replayed",
                file=stderr,
            )
            return EXIT_INPUT
        if args.target[0] == SHOW_KEYWORD:
            return await _show(client, args, project_id, stdout=stdout, stderr=stderr)
        return await _launch(
            client,
            args,
            project_id,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader,
            signal_installer=signal_installer,
        )
    except UsageError as exc:
        print(f"error[usage]: {exc}", file=stderr)
        return EXIT_INPUT
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print(
            f"error[server_timeout]: server did not answer within {REQUEST_TIMEOUT_SECONDS:.0f}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    workspace_root: Path | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    stdin_reader: StdinReader | None = None,
    signal_installer: SignalInstaller | None = None,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    if workspace_root is None:
        workspace_root = probe_workspace_root()

    client = (client_factory or _default_client_factory)(config)
    return asyncio.run(
        _orchestrate(
            args,
            client,
            workspace_root,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader or default_stdin_readline,
            signal_installer=signal_installer or default_signal_installer,
        )
    )
