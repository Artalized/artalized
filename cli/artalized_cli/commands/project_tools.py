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

"""One-shot handlers for ``artalized project tools approve``, ``revoke`` and ``list``.

A sandboxed step sees none of the home folder. These commands keep the owner's list of
tool folders that the steps of one project may read. They write the approvals file on this
machine themselves and never ask a server, which may run on another machine.

An agent step can write the state database and the workspace's ``.git`` file, so neither
chooses the project: the owner's location or ``--project`` names the workspace, and the
state database only confirms that it is registered.
"""

import os
import sys
from argparse import Namespace
from pathlib import Path

from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.dev_server_discovery import local_state_db_path
from artalized_pipeline.git_worktree import read_untrusted_layout
from artalized_pipeline.registered_projects import RegisteredProject, list_registered_projects
from artalized_pipeline.tool_folders import (
    ApprovalsFileError,
    approvals_path,
    approve_folders,
    changed_location_reason,
    load_approvals,
    refusal_reason,
    resolve_folder,
    revoke_folders,
)


class _ToolFoldersError(Exception):
    """A refusal the owner can act on, printed as ``error[code]: message``."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


def run(args: Namespace) -> int:
    """Run one ``project tools`` action for the project the owner's location names."""
    try:
        workspace = _choose_workspace(args.project)
        projects = _registered_projects(workspace)
        if args.tools_action == "approve":
            exit_code = _approve(workspace, projects, args.folders)
        elif args.tools_action == "revoke":
            exit_code = _revoke(workspace, args.folders)
        else:
            exit_code = _list(workspace, projects)
    except _ToolFoldersError as error:
        _print_error(error.code, str(error))
        exit_code = EXIT_INPUT
    except ApprovalsFileError as error:
        _print_error("approvals_damaged", f"{error}. Repair or remove the file, then try again.")
        exit_code = EXIT_RUNTIME
    return exit_code


def _print_error(code: str, message: str) -> None:
    print(f"error[{code}]: {message}", file=sys.stderr)


def _choose_workspace(project: str | None) -> Path:
    """Return the resolved ``--project`` path, else the main checkout of the current directory."""
    if project is not None:
        return resolve_folder(project)
    location = Path.cwd().resolve()
    checkout = next(
        (
            directory
            for directory in (location, *location.parents)
            if os.path.lexists(directory / ".git")
        ),
        None,
    )
    return location if checkout is None else _main_checkout(checkout)


def _main_checkout(checkout: Path) -> Path:
    """Return the main checkout of ``checkout``, which is itself unless it is a linked worktree."""
    layout = read_untrusted_layout(checkout)
    main_checkout: Path | None = None
    if layout is not None and layout.git_directory == checkout / ".git":
        main_checkout = checkout
    elif layout is not None and layout.common_directory.name == ".git":
        main_checkout = layout.common_directory.parent
    if main_checkout is None:
        raise _ToolFoldersError(
            "no_project",
            f"{checkout / '.git'} does not show which repository {checkout} belongs to; "
            "name the project's workspace with --project <path>",
        )
    return main_checkout


def _registered_projects(workspace: Path) -> list[RegisteredProject]:
    """Return every registered project, after checking that ``workspace`` is exactly one of them."""
    state_db_path = local_state_db_path(workspace)
    projects = list_registered_projects(state_db_path)
    if projects is None:
        raise _ToolFoldersError(
            "no_project",
            f"the project list in {state_db_path} cannot be read; register the project with "
            "`artalized project add` on this machine first",
        )
    if workspace not in {resolve_folder(project.workspace_path) for project in projects}:
        raise _ToolFoldersError(
            "no_project",
            f"{workspace} is not the workspace of a registered project; name the workspace with "
            "--project <path> (see `artalized project list`) or register it with "
            "`artalized project add`",
        )
    return projects


def _refusal(folder: Path, projects: list[RegisteredProject]) -> str | None:
    return refusal_reason(
        folder,
        workspaces=[Path(project.workspace_path) for project in projects],
        config_roots=[Path(project.config_root) for project in projects],
    )


def _approve(workspace: Path, projects: list[RegisteredProject], arguments: list[str]) -> int:
    """Approve every folder, or none when one of them cannot be approved."""
    if resolve_folder(approvals_path()).is_relative_to(workspace):
        raise _ToolFoldersError(
            "project_refused",
            f"the workspace {workspace} contains the approvals file {approvals_path()}, so its "
            "steps could approve folders themselves; register a folder that does not contain it",
        )
    folders: list[Path] = []
    for argument in arguments:
        folder = resolve_folder(argument)
        reason = _refusal(folder, projects)
        if reason is not None:
            _print_error("folder_refused", f"{_describe(argument, folder)}: {reason}")
        elif not folder.is_dir():
            _print_error(
                "folder_not_found", f"{_describe(argument, folder)}: it is not an existing folder"
            )
        else:
            folders.append(folder)
    if len(folders) < len(arguments):
        return EXIT_INPUT
    approve_folders(workspace, folders)
    print(f"Workspace: {workspace}")
    for folder in dict.fromkeys(folders):
        print(f"Approved: {folder}")
    return EXIT_OK


def _describe(argument: str, folder: Path) -> str:
    return argument if argument == str(folder) else f"{argument} ({folder})"


def _revoke(workspace: Path, arguments: list[str]) -> int:
    """Withdraw every approved folder that is named, and report the ones that are not approved."""
    approved = load_approvals().get(str(workspace), [])
    folders: list[Path] = []
    for argument in arguments:
        folder = _approved_folder(argument, approved)
        if folder is None:
            _print_error("not_approved", f"{argument} is not approved for {workspace}")
        else:
            folders.append(folder)
    revoked = revoke_folders(workspace, folders)
    print(f"Workspace: {workspace}")
    for folder in revoked:
        print(f"Revoked: {folder}")
    return EXIT_OK if len(folders) == len(arguments) else EXIT_INPUT


def _approved_folder(argument: str, approved: list[str]) -> Path | None:
    """Return the approved folder that ``argument`` names.

    The path itself comes before what it leads to: a link that replaced an approved folder
    must withdraw that folder, and not another approved one behind the link.
    """
    written = Path(os.path.abspath(os.path.expanduser(argument)))
    candidates = (written, resolve_folder(written.parent) / written.name, resolve_folder(written))
    return next((folder for folder in candidates if str(folder) in approved), None)


def _list(workspace: Path, projects: list[RegisteredProject]) -> int:
    """Print one approved folder per line, with the reason when steps no longer get it."""
    folders = load_approvals().get(str(workspace), [])
    if not folders:
        print(f"no tool folders approved for {workspace}")
    for folder in map(Path, folders):
        mark = changed_location_reason(folder)
        if mark is None:
            refusal = _refusal(folder, projects)
            mark = f"refused: {refusal}" if refusal is not None else None
        print(folder if mark is None else f"{folder} ({mark})")
    return EXIT_OK
