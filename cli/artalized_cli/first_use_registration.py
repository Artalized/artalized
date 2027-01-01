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

"""First-use registration for ``artalized run`` / ``ai`` (REQ-CLI-029).

When ``run`` is invoked inside a git repository that no registered project
owns, the caller may register it on the spot. Consent is decided locally before
any connection (a decline never contacts the server); the registration itself is
sent after the connection is up. The pack installed with the project is the one
named by the resolved ``<pack>:<pipeline>`` reference, or the included pack that
ships a bare name, so ``ai review-changes`` runs with no separate install step.
A project registered without that included pack gets it on first use too.
"""

import sys
from pathlib import Path
from typing import NamedTuple, TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.commands import EXIT_OTHER_SERVER
from artalized_cli.pipeline_reference import parse_pipeline_reference
from artalized_cli.project_registration import (
    REGISTRATION_TIMEOUT_SECONDS,
    ProjectRegistrationError,
    default_config_root,
    register_project,
)
from artalized_cli.run_attach import StdinReader
from artalized_pipeline.config_root import bind_config_root, config_root, is_external
from artalized_pipeline.git_worktree import linked_worktree_owner
from artalized_pipeline.pack_resolution import first_party_pack_names, platform_pack_root

ACCEPTING_ANSWERS: frozenset[str] = frozenset({"y", "yes"})


class PendingRegistration(NamedTuple):
    """A registration the caller consented to, performed once connected."""

    toplevel: Path
    packs: list[str]


def default_is_interactive() -> bool:
    """True when both stdin and stderr are terminals, so a prompt can be answered."""
    return sys.stdin.isatty() and sys.stderr.isatty()


def packs_for_reference(reference: str) -> list[str]:
    """The packs a first-use registration installs for ``reference``.

    A qualified ``<pack>:<pipeline>`` reference names its pack; the pack segment
    is the install name. A bare name derives the included pack that ships it, if
    there is exactly one.

    Raises:
        PipelineReferenceError: When ``reference`` is malformed.
    """
    pack, _pipeline = parse_pipeline_reference(reference)
    pack = pack or included_pack_of(reference)
    return [pack] if pack else []


def included_pack_of(reference: str) -> str | None:
    """The pack shipped with Artalized that holds the pipeline ``reference`` names, or None.

    A bare name that more than one included pack ships names none of them.
    """
    named_pack, pipeline = parse_pipeline_reference(reference)
    holders = [
        pack
        for pack in first_party_pack_names()
        if named_pack in (None, pack) and _ships_pipeline(pack, pipeline)
    ]
    return holders[0] if len(holders) == 1 else None


def _ships_pipeline(pack: str, pipeline: str) -> bool:
    root = platform_pack_root(pack)
    return root is not None and (root / "pipelines" / f"{pipeline}.yaml").is_file()


async def add_missing_pipeline(
    client: RequestCapableClient,
    project_id: str,
    workspace_root: Path,
    reference: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> bool:
    """Give a registered project the pipeline ``reference`` names when it lacks it; True when added.

    The repository's own file comes first, then the included pack that ships the name.
    """
    own_address = own_pipeline_address(workspace_root, reference)
    if own_address is not None:
        return await _register_own_pipeline(
            client, workspace_root, own_address, stdout=stdout, stderr=stderr
        )
    pack = included_pack_of(reference)
    return pack is not None and await _install_included_pack(
        client, project_id, pack, stdout=stdout, stderr=stderr
    )


def _project_repository(workspace_root: Path) -> Path:
    return linked_worktree_owner(workspace_root) or workspace_root


def own_pipeline_address(workspace_root: Path, reference: str) -> str | None:
    """The address of the pipeline file the repository holds under a bare name, or None.

    A project registered from the
    command line keeps its configuration outside the repository, where the logical
    address ``.artalized/...`` leads; the leading ``./`` names the repository's own file.
    """
    pack, name = parse_pipeline_reference(reference)
    repository = _project_repository(workspace_root)
    relative = f".artalized/pipelines/{name}.yaml"
    if pack is not None or not (repository / relative).is_file():
        return None
    return f"./{relative}" if is_external(repository, config_root(repository)) else relative


async def _register_own_pipeline(
    client: RequestCapableClient,
    workspace_root: Path,
    address: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> bool:
    reply = await client.request(
        {
            "type": "register_pipeline",
            "workspace": str(_project_repository(workspace_root).resolve()),
            "pipeline_config": address,
        },
        expected_types=("pipeline_registered", "error"),
        timeout=REGISTRATION_TIMEOUT_SECONDS,
    )
    registered = reply.get("type") == "pipeline_registered"
    if registered:
        print(f"registered this project's pipeline {address}", file=stdout)
    else:
        print(
            f"error[pipeline_registration_failed]: {address}: "
            f"{reply.get('message', 'the server refused it')}",
            file=stderr,
        )
    return registered


async def _install_included_pack(
    client: RequestCapableClient, project_id: str, pack: str, *, stdout: TextIO, stderr: TextIO
) -> bool:
    reply = await client.request(
        {"type": "install_packs", "project_id": project_id, "packs": [pack]},
        expected_types=("packs_installed", "error"),
        timeout=REGISTRATION_TIMEOUT_SECONDS,
    )
    installed = reply.get("type") == "packs_installed"
    if installed:
        print(f"added the included pack {pack} to this project", file=stdout)
    else:
        print(
            f"error[pack_install_failed]: could not add the included pack {pack}: "
            f"{reply.get('message', 'the server refused it')}",
            file=stderr,
        )
    return installed


def confirm_registration(
    toplevel: Path,
    packs: list[str],
    *,
    stdin_reader: StdinReader,
    stderr: TextIO,
    home: Path | None = None,
) -> bool:
    """Ask the caller to register ``toplevel``; only ``y``/``yes`` accepts."""
    pack_text = ", ".join(packs) if packs else "no packs"
    config_root = default_config_root(toplevel, home)
    stderr.write(
        f"{toplevel} is not an Artalized project. Register it "
        f"(config kept in {config_root}) and install packs: {pack_text}? [y/N] "
    )
    stderr.flush()
    return stdin_reader().strip().lower() in ACCEPTING_ANSWERS


def _describe_failures(reply: dict) -> list[str]:
    lines = [f"warning: {warning}" for warning in reply.get("warnings") or []]
    for error in reply.get("pipeline_errors") or []:
        detail = error.get("message") if isinstance(error, dict) else None
        lines.append(f"error: {detail or error}")
    return lines


async def perform_registration(
    client: RequestCapableClient,
    pending: PendingRegistration,
    *,
    stdout: TextIO,
    stderr: TextIO,
    home: Path | None = None,
) -> int | None:
    """Register ``pending`` and bind its config root.

    Returns ``None`` on success, else the process exit code to stop with (the
    error has been printed). A refusal or a pack-install failure is a server
    failure and returns ``EXIT_OTHER_SERVER``.
    """
    try:
        reply = await register_project(client, pending.toplevel, packs=pending.packs, home=home)
    except ProjectRegistrationError as exc:
        print(
            f"error[{exc.code}]: registration failed: {exc}; fix that and re-run with "
            "--register, or check the server with `artalized doctor`",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    for line in _describe_failures(reply):
        print(line, file=stderr)
    if reply.get("pipeline_errors"):
        print(
            "error[pack_install_failed]: registration failed: a pack pipeline failed to "
            "install (details above); fix the cause and re-run with --register",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    if reply.get("config_root"):
        bind_config_root(pending.toplevel, reply["config_root"])
    installed = reply.get("packs_installed") or pending.packs
    pack_text = ", ".join(installed) if installed else "no packs"
    project_name = reply.get("name", pending.toplevel.name)
    print(f"registered project {project_name} (packs: {pack_text})", file=stdout)
    return None
