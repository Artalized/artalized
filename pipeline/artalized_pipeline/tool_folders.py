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

"""The owner's tool folder approvals: where they are kept and which folders are refused.

A sandboxed step sees none of the home folder. The owner can approve tool folders per
project; steps of that project then read those folders. The approvals live outside every
repository and outside the state database, because a step can write both.

The CLI is the only writer. The refusal rules are shared by the CLI, which applies them
when a folder is approved, and the engine, which applies them again when a step starts.
When a step misses a tool that the host has, the engine names the folders to approve.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import sys
import tempfile
import tomllib
from collections.abc import Callable, Iterable, Iterator
from contextlib import AbstractContextManager
from dataclasses import replace
from pathlib import Path

from .config_root import config_root
from .host_claude_session import CLAUDE_CONFIG_DIR_ENV_VAR, host_claude_config_dir
from .host_file_lock import exclusive_file_lock
from .registered_projects import list_registered_projects
from .sandbox import (
    _BASE_RUNTIME_PATHS,
    _NON_TOOLCHAIN_PREFIXES,
    _SHEBANG_PROBE_BYTES,
    SandboxPolicy,
    _has_installation_shape,
    _shebang_interpreter,
    _shebang_program,
    _tool_folder_path_entry,
    _venv_root,
)

_PLATFORM_DATA_DIRNAME = ".artalized"
_APPROVALS_FILENAME = "tool-folders.json"

# Relative to the home folder. A store counts when it is absent too, so an approval stays
# safe if the store is created later.
_CREDENTIAL_STORES: tuple[str, ...] = (
    ".ssh",
    ".gnupg",
    ".aws",
    ".azure",
    ".kube",
    ".docker",
    ".password-store",
    ".netrc",
    ".git-credentials",
    ".npmrc",
    ".yarnrc.yml",
    ".pypirc",
    ".vault-token",
    ".cargo/credentials.toml",
    ".cargo/credentials",
    ".gem/credentials",
    ".m2/settings.xml",
    ".gradle/gradle.properties",
    ".terraform.d/credentials.tfrc.json",
    ".config/gh",
    ".config/gcloud",
    ".config/git",
    ".config/containers",
    ".config/op",
    ".config/rclone",
    ".config/pypoetry",
    ".config/composer",
    ".local/share/keyrings",
    ".local/share/kwalletd",
    ".local/share/uv/credentials",
    "Library/Keychains",
    # Assistants.
    ".claude",
    ".claude.json",
    ".codex",
    ".gemini",
    ".copilot",
    ".config/github-copilot",
    # Browser and mail profiles.
    ".mozilla",
    ".thunderbird",
    ".config/google-chrome",
    ".config/chromium",
    ".config/BraveSoftware",
    ".config/microsoft-edge",
    ".config/vivaldi",
    ".config/opera",
    ".var/app",
    "snap/firefox",
    "snap/chromium",
    "Library/Application Support/Google/Chrome",
    "Library/Application Support/Firefox",
)

# Refused themselves; a folder inside one, such as /opt/node, can be a tool folder.
_SYSTEM_DIRECTORIES: frozenset[Path] = _NON_TOOLCHAIN_PREFIXES | {
    Path(path) for path in ("/media", "/mnt", "/snap", "/usr/local", "/var/tmp")
}

# Refused with everything inside them: a step must not see these.
_HIDDEN_SYSTEM_DIRECTORIES: tuple[Path, ...] = tuple(
    Path(path)
    for path in (
        "/boot",
        "/dev",
        "/etc",
        "/proc",
        "/run",
        "/sys",
        "/var/backups",
        "/var/cache",
        "/var/db",
        "/var/lib",
        "/var/log",
        "/var/mail",
        "/var/run",
        "/var/spool",
    )
)

# The standard folders of /usr/local; another one there, such as /usr/local/go, is a tool.
_USR_LOCAL_STANDARD_NAMES: frozenset[str] = frozenset(
    {"bin", "etc", "games", "include", "lib", "lib64", "libexec", "man", "sbin", "share", "src"}
)

_BARE_NAME = r"[A-Za-z0-9_][A-Za-z0-9._+-]*"

# What sh and bash write for a missing command, and env for a missing interpreter.
_NOT_FOUND_FORMS: tuple[re.Pattern[str], ...] = (
    re.compile(rf".+: (?P<name>{_BARE_NAME}): (?:command )?not found"),
    re.compile(
        rf"(?:\S*/)?env: ['\u2018](?P<name>{_BARE_NAME})['\u2019]: No such file or directory"
    ),
)

# The `env` of uutils, which Ubuntu 26.04 uses, adds this line after its "not found" line.
_ENV_ADVICE_PREFIX = "env: use -[v]S "

_RUSTUP = "rustup"
_NODE_MODULES = "node_modules"


class ApprovalsFileError(Exception):
    """The approvals file exists but cannot be used; it grants nothing and is never overwritten."""

    def __init__(self, path: Path, reason: str) -> None:
        self.path = path
        self.reason = reason
        super().__init__(f"the tool folder approvals file {path} is damaged: {reason}")


def approvals_path() -> Path:
    """Return the approvals file of the current home folder."""
    return Path.home() / _PLATFORM_DATA_DIRNAME / _APPROVALS_FILENAME


def resolve_folder(path: str | Path) -> Path:
    """Return ``path`` absolute, with ``~`` expanded and every link followed."""
    # realpath and not Path.resolve, which raises on a link loop before Python 3.13.
    return Path(os.path.realpath(os.path.expanduser(path)))


def load_approvals() -> dict[str, list[str]]:
    """Return the approved folders per resolved workspace path; empty when there is no file.

    Raises:
        ApprovalsFileError: The file cannot be read, is not JSON or has the wrong shape.
    """
    path = approvals_path()
    try:
        approvals = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except OSError as error:
        raise ApprovalsFileError(path, f"it cannot be read ({error.strerror})") from error
    except (ValueError, RecursionError) as error:
        raise ApprovalsFileError(path, f"it is not valid JSON ({error})") from error
    if not _has_approvals_shape(approvals):
        raise ApprovalsFileError(
            path, "it does not map absolute workspace paths to lists of absolute folder paths"
        )
    return approvals


def _has_approvals_shape(approvals: object) -> bool:
    return isinstance(approvals, dict) and all(
        _is_absolute_path(workspace)
        and isinstance(folders, list)
        and all(_is_absolute_path(folder) for folder in folders)
        for workspace, folders in approvals.items()
    )


def _is_absolute_path(value: object) -> bool:
    return (
        isinstance(value, str)
        and os.path.isabs(value)
        and "\0" not in value
        and _is_file_system_text(value)
    )


def _is_file_system_text(value: str) -> bool:
    """JSON can hold a lone surrogate, which no path can and which the os calls raise on."""
    try:
        os.fsencode(value)
    except UnicodeEncodeError:
        return False
    return True


def approve_folders(workspace: Path, folders: Iterable[Path]) -> None:
    """Add ``folders`` to the approvals of ``workspace``, all of them already resolved.

    The caller has checked each folder with :func:`refusal_reason` first.

    Raises:
        ApprovalsFileError: The existing file is damaged; it is left as it is.
    """
    with _locked_approvals_file():
        approvals = load_approvals()
        approved = approvals.get(str(workspace), [])
        approvals[str(workspace)] = list(dict.fromkeys([*approved, *map(str, folders)]))
        _write_approvals(approvals)


def revoke_folders(workspace: Path, folders: Iterable[Path]) -> list[Path]:
    """Withdraw ``folders`` from ``workspace`` and return the ones that were approved.

    Folders are matched as given, so one that is gone or was replaced can be withdrawn.

    Raises:
        ApprovalsFileError: The existing file is damaged; it is left as it is.
    """
    with _locked_approvals_file():
        approvals = load_approvals()
        approved = approvals.get(str(workspace), [])
        revoked = [folder for folder in dict.fromkeys(folders) if str(folder) in approved]
        if revoked:
            remaining = [folder for folder in approved if Path(folder) not in revoked]
            if remaining:
                approvals[str(workspace)] = remaining
            else:
                del approvals[str(workspace)]
            _write_approvals(approvals)
    return revoked


def _locked_approvals_file() -> AbstractContextManager[None]:
    """Create the platform folder when needed and lock out every other writer."""
    path = approvals_path()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    # A separate lock file, because each write replaces the approvals file itself.
    return exclusive_file_lock(path.with_name(f"{path.name}.lock"))


def _write_approvals(approvals: dict[str, list[str]]) -> None:
    """Replace the file as a whole, so a reader never sees half of it."""
    path = approvals_path()
    # mkstemp creates the file readable and writable by its owner only.
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(approvals, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def refusal_reason(
    folder: Path, *, workspaces: Iterable[Path], config_roots: Iterable[Path]
) -> str | None:
    """Return why ``folder`` cannot be approved, or None when it can.

    ``folder`` is a resolved path (:func:`resolve_folder`). ``workspaces`` and
    ``config_roots`` are the ones the caller knows; this function never reads the project
    list, which an agent step can alter.
    """
    homes = _written_and_resolved(Path.home())
    reason: str | None = None
    if os.pathsep in str(folder):
        reason = f"its path contains '{os.pathsep}', which separates the entries of PATH"
    elif folder in homes:
        reason = "it is the home folder"
    elif any(home.is_relative_to(folder) for home in homes):
        reason = "it contains the home folder"
    elif _is_system_directory(folder, homes):
        reason = "it is a system directory"
    else:
        reason = _overlap_reason(folder, _protected_paths(homes, workspaces, config_roots))
    return reason


def private_data_reason(folder: Path) -> str | None:
    """Return why no step may reach ``folder``, a resolved path, or None when one may.

    A step never gets the home folder as a whole, the platform's own data or a store of
    credentials, whatever the owner linked or approved.
    """
    homes = _written_and_resolved(Path.home())
    if folder in homes:
        return "it is the home folder"
    if any(home.is_relative_to(folder) for home in homes):
        return "it contains the home folder"
    return _overlap_reason(folder, _protected_paths(homes, (), ()))


def _overlap_reason(folder: Path, protected: Iterable[tuple[Path, str]]) -> str | None:
    return next(
        (
            f"it {relation} {description}"
            for path, description in protected
            if (relation := _overlap(folder, path)) is not None
        ),
        None,
    )


def _is_system_directory(folder: Path, homes: tuple[Path, ...]) -> bool:
    is_standard_folder = (
        folder in _SYSTEM_DIRECTORIES
        or folder.parent == Path("/usr")
        or (folder.parent == Path("/usr/local") and folder.name in _USR_LOCAL_STANDARD_NAMES)
        # /bin and its like are links on most hosts, so compare where they lead as well.
        or folder in {resolve_folder(path) for path in _BASE_RUNTIME_PATHS}
    )
    # The home folder of a service account can be inside /var/lib.
    is_hidden = any(folder.is_relative_to(path) for path in _HIDDEN_SYSTEM_DIRECTORIES) and not any(
        folder.is_relative_to(home) for home in homes
    )
    return is_standard_folder or is_hidden


def _protected_paths(
    homes: tuple[Path, ...], workspaces: Iterable[Path], config_roots: Iterable[Path]
) -> Iterator[tuple[Path, str]]:
    """Yield each path an approval must not touch, as written and resolved, with its description."""
    for data_root in (*(home / _PLATFORM_DATA_DIRNAME for home in homes), *config_roots):
        for path in _written_and_resolved(data_root):
            yield path, f"the platform's own data ({data_root})"
    for home in homes:
        for store in _CREDENTIAL_STORES:
            for path in _written_and_resolved(home / store):
                yield path, f"the credential store ~/{store}"
    # The default location is in the list above, so this only adds one the variable names.
    for path in _written_and_resolved(host_claude_config_dir()):
        yield path, f"the credential store named by {CLAUDE_CONFIG_DIR_ENV_VAR}"
    for workspace in workspaces:
        for path in _written_and_resolved(workspace):
            yield path, f"the project workspace {workspace}"


def _written_and_resolved(path: Path) -> tuple[Path, ...]:
    expanded = Path(os.path.abspath(os.path.expanduser(path)))
    return tuple(dict.fromkeys((expanded, resolve_folder(expanded))))


def _overlap(folder: Path, protected: Path) -> str | None:
    """Return how ``folder`` relates to ``protected``, or None when neither holds the other."""
    relation: str | None = None
    if folder == protected:
        relation = "is"
    elif folder.is_relative_to(protected):
        relation = "is inside"
    elif protected.is_relative_to(folder):
        relation = "contains"
    return relation


def warn_on_stderr(warning: str) -> None:
    print(warning, file=sys.stderr)


def with_approved_tool_folders(
    policy: SandboxPolicy, report_warning: Callable[[str], None] = warn_on_stderr
) -> SandboxPolicy:
    """Return ``policy`` with the tool folders the owner approved for its workspace.

    Every approval is checked again, against what this step can write. One that no longer
    holds is left out with a warning through ``report_warning``; it never fails the step.

    A single file inside an accepted folder that an owner link made writable becomes
    read-only, so this also withdraws that write access.
    """
    accepted: list[Path] = []
    for folder in _usable_approvals(policy, report_warning):
        candidate = _with_linked_files_read_only(policy, folder)
        reason = _skip_reason(folder, candidate)
        if reason is None:
            policy = candidate
            accepted.append(folder)
        else:
            report_warning(
                f"warning: the approved tool folder {folder} is left out of this step: {reason}"
            )
    return replace(policy, tool_folders=tuple(accepted))


def _with_linked_files_read_only(policy: SandboxPolicy, folder: Path) -> SandboxPolicy:
    """Return ``policy`` with every writable single file inside ``folder`` made read-only.

    Without a git ignore rule, the Python link of a virtual environment counts as an owner
    link, which binds the one file it leads to writable. That must neither keep the approved
    folder out of the step nor leave a file of it writable.
    """
    linked_files = {
        destination: source
        for destination, source in policy.writable_binds.items()
        if source.is_relative_to(folder) and os.path.isfile(source)
    }
    return replace(
        policy,
        writable_binds={
            destination: source
            for destination, source in policy.writable_binds.items()
            if destination not in linked_files
        },
        file_binds={**linked_files, **policy.file_binds},
    )


def _usable_approvals(policy: SandboxPolicy, report_warning: Callable[[str], None]) -> list[Path]:
    """Return the folders approved for the policy's workspace, or none when the file is unsafe."""
    folders: list[str] = []
    try:
        folders = load_approvals().get(str(policy.workspace_root), [])
    except ApprovalsFileError as error:
        report_warning(f"warning: {error}; this step runs without approved tool folders")
    if folders and any(
        path.is_relative_to(writable)
        for path in _written_and_resolved(approvals_path())
        for writable in policy.writable_locations()
    ):
        report_warning(
            f"warning: the tool folder approvals file {approvals_path()} is ignored: "
            "it is inside a path this step can write"
        )
        folders = []
    return [Path(folder) for folder in folders]


def _skip_reason(folder: Path, policy: SandboxPolicy) -> str | None:
    """Return why an approved ``folder`` is not given to the step, or None when it is."""
    return (
        changed_location_reason(folder)
        or _refusal_for_step(policy, folder)
        or next(
            (
                f"it {relation} {writable}, which this step can write"
                for writable in policy.writable_locations()
                if (relation := _overlap(folder, writable)) is not None
            ),
            None,
        )
    )


def changed_location_reason(folder: Path) -> str | None:
    """Return why an approved ``folder`` is no longer the folder on disk, or None when it is."""
    target = resolve_folder(folder)
    reason: str | None = None
    if target != folder:
        # Never followed: the owner approved the old location, not the new one.
        reason = f"it is replaced by a link to {target}"
    elif not os.path.isdir(folder):
        reason = "it is missing or not a folder"
    return reason


def missing_tool_hint(policy: SandboxPolicy, stderr: str, db_path: Path | None) -> str | None:
    """Return how to approve the tool a step missed, or None when the host has no such tool.

    ``stderr`` comes from the step and is not trusted: only a bare command name is taken from
    it, and nothing is run. ``db_path`` is read only to tell that the workspace is not
    registered; without a readable project list the hint says nothing about that.
    """
    command = _missing_command(stderr)
    hint: str | None = None
    try:
        found = _find_on_engine_path(command) if command is not None else None
        if command is not None and found is not None:
            hint = _describe_missing_tool(policy, command, found, db_path)
    except OSError:
        # An unreadable folder on the way must not replace the step's own failure.
        hint = None
    return hint


def _missing_command(stderr: str) -> str | None:
    """Return the bare name that a shell or ``env`` reports as not found on the last line."""
    lines = [line for line in stderr.rstrip().splitlines() if _ENV_ADVICE_PREFIX not in line]
    match = next(
        (match for form in _NOT_FOUND_FORMS if lines and (match := form.fullmatch(lines[-1]))),
        None,
    )
    return match["name"] if match is not None else None


def _find_on_engine_path(command: str) -> Path | None:
    found = shutil.which(command)
    return Path(os.path.abspath(found)) if found is not None else None


def _describe_missing_tool(
    policy: SandboxPolicy, command: str, found: Path, db_path: Path | None
) -> str:
    toolchain = _rustup_toolchain(found)
    if toolchain is not None:
        folders = [] if _step_sees(policy, toolchain) else [toolchain]
    else:
        folders = _folders_to_approve(policy, found)
    reasons: list[str] = []
    if folders:
        reasons.extend(
            f"This approval is refused for {folder}: {reason}. Install the tool in another folder."
            for folder in folders
            if (reason := _refusal_for_step(policy, folder)) is not None
        )
    else:
        folders = [resolve_folder(found.parent)]
        reasons.append(
            "The step already sees everything this tool needs, so no approval is needed: "
            "the step's own PATH does not name the tool's folder."
        )
    if _is_unregistered(policy.workspace_root, db_path):
        reasons.append(
            f"The workspace {policy.workspace_root} is not registered as a project: "
            "register it first."
        )
    approve = shlex.join(
        ["artalized", "project", "tools", "approve", "--project", str(policy.workspace_root)]
        + [str(folder) for folder in folders]
    )
    return "\n".join(
        [
            f"The step did not find '{command}', which is in {found.parent} on the server's "
            "machine. To let the steps of this project use it, run:",
            f"  {approve}",
            *reasons,
        ]
    )


def _is_unregistered(workspace: Path, db_path: Path | None) -> bool:
    projects = list_registered_projects(db_path)
    return projects is not None and workspace not in {
        resolve_folder(project.workspace_path) for project in projects
    }


def _refusal_for_step(policy: SandboxPolicy, folder: Path) -> str | None:
    return refusal_reason(
        folder,
        workspaces=[policy.workspace_root],
        config_roots=[config_root(policy.workspace_root)],
    )


def _rustup_toolchain(found: Path) -> Path | None:
    """Return the toolchain folder behind a rustup proxy, or None when ``found`` is not one.

    A proxy looks for its toolchain in the step's own home folder, so approving the proxy
    does not help. ``rustup`` itself is never run, because it can install a toolchain.
    """
    sibling = found.with_name(_RUSTUP)
    is_proxy = found.name != _RUSTUP and (
        resolve_folder(found).name == _RUSTUP
        # Older versions of rustup make each proxy a hard link.
        or (sibling.exists() and os.path.samefile(sibling, found))
    )
    toolchain: Path | None = None
    if is_proxy:
        rustup_home = Path.home() / ".rustup"
        candidates = [
            *_default_toolchains(rustup_home),
            *sorted((rustup_home / "toolchains").glob("*")),
        ]
        toolchain = next(
            (
                resolve_folder(candidate)
                for candidate in candidates
                if os.path.isfile(candidate / "bin" / found.name)
            ),
            None,
        )
    return toolchain


def _default_toolchains(rustup_home: Path) -> list[Path]:
    """Return where the default toolchain can be; its name may leave out the host."""
    try:
        settings = tomllib.loads((rustup_home / "settings.toml").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        settings = {}
    default = settings.get("default_toolchain")
    names = [default, f"{default}-{settings.get('default_host_triple')}"] if default else []
    return [rustup_home / "toolchains" / name for name in map(str, names)]


def _folders_to_approve(policy: SandboxPolicy, found: Path) -> list[Path]:
    """Return the folders the step lacks to run ``found`` by name, the widest ones only."""
    folders = _folders_of_executable(policy, found, by_name=True)
    command_folders = {resolve_folder(found.parent)}
    interpreter = _interpreter_of(resolve_folder(found))
    if interpreter is not None:
        path, by_name = interpreter
        folders += _folders_of_executable(policy, path, by_name=by_name)
        if by_name:
            command_folders.add(resolve_folder(path.parent))
    return _without_covered(list(dict.fromkeys(folders)), command_folders)


def _folders_of_executable(policy: SandboxPolicy, executable: Path, *, by_name: bool) -> list[Path]:
    """Return the folders the step lacks to run ``executable``, found by name or by its path."""
    folder = resolve_folder(executable.parent)
    is_reached = folder in _step_path(policy) if by_name else _step_sees(policy, folder)
    folders = [] if is_reached else [folder]

    needed: list[Path] = []
    environment = _venv_root(executable)
    if environment is not None:
        needed.append(resolve_folder(environment))
    link = executable
    while link.is_symlink():
        # The step follows each link by its text, so every folder on the way has to be there.
        needed.append(resolve_folder(link.parent))
        link = link.parent / os.readlink(link)
    target = resolve_folder(executable)
    if not _step_sees(policy, target):
        needed.append(_installation_folder(policy, target))
    return folders + [folder for folder in needed if not _step_sees(policy, folder)]


def _installation_folder(policy: SandboxPolicy, target: Path) -> Path:
    """Return the folder that holds a tool with the libraries it loads from beside it."""
    installation = target.parent
    if _NODE_MODULES in target.parts[:-1]:
        outermost = Path(*target.parts[: target.parts.index(_NODE_MODULES) + 1])
        prefix = outermost.parent.parent
        is_installation = outermost.parent.name == "lib" and os.path.isdir(prefix / "bin")
        installation = outermost
    else:
        prefix = target.parent.parent
        is_installation = target.parent.name == "bin" and _has_installation_shape(prefix)
    if is_installation and _refusal_for_step(policy, prefix) is None:
        installation = prefix
    return installation


def _interpreter_of(script: Path) -> tuple[Path, bool] | None:
    """Return the interpreter on the first line of ``script`` and whether it is found by name."""
    named = _shebang_interpreter(script)
    interpreter: tuple[Path, bool] | None = None
    if named is not None and named.name == "env":
        command = _command_of_env(script)
        found = _find_on_engine_path(command) if command is not None else None
        interpreter = (found, True) if found is not None else None
    elif named is not None and named.exists():
        interpreter = (named, False)
    return interpreter


def _command_of_env(script: Path) -> str | None:
    """Return the bare name of the command an ``env`` first line runs, or None without one."""
    with script.open("rb") as handle:
        first_line = handle.readline(_SHEBANG_PROBE_BYTES).decode("utf-8", "replace")
    command = _shebang_program(first_line)
    return command if command is not None and re.fullmatch(_BARE_NAME, command) else None


def _step_path(policy: SandboxPolicy) -> set[Path]:
    entries = policy.sandbox_env()["PATH"].split(os.pathsep)
    return {resolve_folder(entry) for entry in entries if entry}


def _step_sees(policy: SandboxPolicy, path: Path) -> bool:
    visible = (
        *map(Path, _BASE_RUNTIME_PATHS),
        *policy.writable_locations(),
        *policy.readable_paths,
        *policy.tool_folders,
    )
    return any(path.is_relative_to(folder) for folder in visible)


def _without_covered(folders: list[Path], command_folders: set[Path]) -> list[Path]:
    """Drop each folder inside another one, unless its commands would then leave the PATH."""

    def reached(approved: list[Path]) -> set[Path]:
        entries = {resolve_folder(_tool_folder_path_entry(folder)) for folder in approved}
        return entries & command_folders

    remaining = folders
    for folder in folders:
        others = [other for other in remaining if other != folder]
        is_covered = any(folder.is_relative_to(other) for other in others)
        if is_covered and reached(others) == reached(remaining):
            remaining = others
    return remaining
