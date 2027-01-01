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

import logging
import subprocess
from pathlib import Path
from typing import Protocol

from artalized_pipeline import git_exclude
from artalized_pipeline.server_discovery import is_git_workspace_root

from .config_root import config_root, engine_config_root_args
from .pack_dependencies_file import PackDependencyDeclarationError, declared_pack_names
from .pack_resolution import (
    PackResolutionError,
    authored_pack_root,
    fetched_pack_source,
    is_first_party_pack,
    is_referenced_pack,
    personal_pack_root,
    validate_referenced_packs,
)

_logger = logging.getLogger(__name__)


class DeployerError(RuntimeError):
    """Raised when an external deploy command exits non-zero or is unavailable."""

    def __init__(self, command: str, stderr: str) -> None:
        super().__init__(f"{command} failed: {stderr.strip() or '(no stderr)'}")
        self.command = command
        self.stderr = stderr


def installed_pack_names(path: Path) -> set[str]:
    """Names of the fetched packs currently deployed into *path*'s workspace.

    A fetched pack is deployed as a directory under `.artalized/packs-fetched/`,
    so the directory listing is the inventory. Used to tell which packs an
    install actually added when the caller did not name them itself. Authored
    packs are deliberately excluded: an install never adds one, so it never
    belongs in a before/after diff of what an install did.
    """
    packs_dir = fetched_pack_source(path)
    if not packs_dir.is_dir():
        return set()
    return {entry.name for entry in packs_dir.iterdir() if entry.is_dir()}


class WorkspaceDeployer(Protocol):
    """Abstraction over external commands that mutate a target workspace.

    The server never invokes `git` or `artalized-engine` directly from handler code;
    it depends on this protocol so tests can inject a fake recorder and
    production wires in `SubprocessWorkspaceDeployer`.

    Both install methods return the names of the packs they installed, so the
    caller can act on a pack's newly-deployed contents without re-deriving what
    the engine decided to install.
    """

    def is_git_repo(self, path: Path) -> bool: ...

    def git_init(self, path: Path) -> None: ...

    def base_deploy(self, path: Path) -> None: ...

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]: ...

    def install_declared_packs(self, path: Path) -> list[str]: ...

    def ensure_local_exclude(self, path: Path) -> None: ...

    def tracked_artalized_files(self, path: Path) -> list[str]: ...


class SubprocessWorkspaceDeployer:
    """Production `WorkspaceDeployer` that shells out to `git` and `artalized-engine`.

    The server and pipeline engine are independent packages that integrate only
    through the CLI/subprocess contract (see `server/artalized_server/packs.py`
    header), not by importing each other's code, so `git init`, base deploy, and
    multi-pack install all route through `subprocess.run`.

    `artalized_root` is passed to `artalized-engine install-packs` so the CLI knows
    where to read `packs/` from. `artalized-engine deploy` does not need it
    because it reads its templates from the pipeline package itself.
    """

    def __init__(self, artalized_root: Path) -> None:
        self._artalized_root = artalized_root

    def is_git_repo(self, path: Path) -> bool:
        return is_git_workspace_root(path)

    def git_init(self, path: Path) -> None:
        self._run(["git", "init"], cwd=path, command_label="git init")

    def base_deploy(self, path: Path) -> None:
        self._run(
            ["artalized-engine", *engine_config_root_args(path), "deploy", str(path)],
            cwd=None,
            command_label="artalized-engine deploy",
        )

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        """Make the named packs usable in *path*, returning the names it added.

        A first-party pack is dropped from the subprocess selection rather than
        passed through: it resolves from the running platform and the engine
        refuses to install it (REQ-PLATFORM-031 AC-001). A pack the workspace
        authors itself is dropped the same way. It is still returned,
        because the caller reconciles the pipelines of every name it asked for
        and a platform-resolved pack ships pipelines like any other -- that is
        what makes "registers without a workspace install" true.
        """
        if not pack_names:
            # Empty selection is a no-op — skip the subprocess entirely so the
            # init path still completes cleanly when the caller chose no packs.
            return []
        # A referenced pack (REQ-PLATFORM-070) is read in place from its checkout
        # and never installed, exactly like a platform pack. A pack in the
        # operator's personal source (REQ-PACK-022) is the same: it resolves from
        # where it lives for every project, so naming it installs nothing and
        # writes nothing into the workspace -- unless the project itself declares
        # a pack of that name, which the declared-dependency pass installs and
        # which then wins for this project. A pack the workspace authors itself
        # (REQ-BUG-018) is likewise read in place from `.artalized/packs/`: the
        # engine has no source to install it from, so naming it is the rescan --
        # the caller reconciles its pipelines.
        installable = [
            name
            for name in pack_names
            if not is_first_party_pack(name)
            and not is_referenced_pack(path, name)
            and not authored_pack_root(path, name).is_dir()
            and not self._resolves_from_personal_source(path, name)
        ]
        if installable:
            self._run(
                [
                    "artalized-engine",
                    *engine_config_root_args(path),
                    "install-packs",
                    str(path),
                    "--artalized-root",
                    str(self._artalized_root),
                    "--packs",
                    ",".join(installable),
                ],
                cwd=None,
                command_label="artalized-engine install-packs",
            )
        # The engine installs exactly the requested selection or fails the whole
        # command, so the request is the result once _run returns.
        return list(pack_names)

    def _resolves_from_personal_source(self, path: Path, name: str) -> bool:
        """Whether *name* is a personal pack this workspace does not itself declare."""
        if personal_pack_root(name) is None:
            return False
        try:
            return name not in declared_pack_names(path)
        except PackDependencyDeclarationError:
            return True

    def install_declared_packs(self, path: Path) -> list[str]:
        """Install any packs declared in `.artalized/dependencies.json` that are not yet installed.

        Reads the workspace dependency manifest and invokes `artalized-engine install-packs`
        without `--packs` so the engine resolves and installs only the missing
        declared packs. A missing manifest is a no-op — the subprocess is skipped
        entirely so registration proceeds unchanged.

        Returns the names of the packs this call made usable. A third-party pack
        is recovered by comparing the deployed pack namespace before and after,
        rather than by parsing the command's human-readable output. A declared
        first-party pack installs nothing -- it resolves from the platform -- so
        it is added from the declaration itself: it is usable in this workspace
        and its pipelines are the caller's to reconcile (REQ-PLATFORM-031 AC-002).
        A referenced pack (REQ-PLATFORM-070) is treated the same way, after its
        checkout is validated.
        """
        deps_path = config_root(path) / "dependencies.json"
        if not deps_path.exists():
            return []

        self._refuse_unusable_referenced_packs(path)
        before = installed_pack_names(path)
        self._run(
            [
                "artalized-engine",
                *engine_config_root_args(path),
                "install-packs",
                str(path),
                "--artalized-root",
                str(self._artalized_root),
            ],
            cwd=None,
            command_label="artalized-engine install-packs (declared deps)",
        )
        added = installed_pack_names(path) - before
        resolved_without_install = {
            name
            for name in declared_pack_names(path)
            if is_first_party_pack(name) or is_referenced_pack(path, name)
        }
        return sorted(added | resolved_without_install)

    def _refuse_unusable_referenced_packs(self, path: Path) -> None:
        """Fail fast on a referenced pack the workspace cannot resolve (REQ-PLATFORM-070).

        A missing checkout or a pack name two sources share is refused before the
        workspace is registered, naming the fix; a checkout at another revision
        only logs a warning, which `validate_referenced_packs` emits itself.
        """
        try:
            validate_referenced_packs(path)
        except PackResolutionError as exc:
            raise DeployerError("referenced packs", str(exc)) from exc

    def ensure_local_exclude(self, path: Path) -> None:
        """Add `.artalized/` to the repo-local exclude file (idempotent)."""
        try:
            git_exclude.ensure_artalized_excluded(path)
        except git_exclude.GitExcludeError as exc:
            raise DeployerError("git exclude", str(exc)) from exc

    def tracked_artalized_files(self, path: Path) -> list[str]:
        """Files under `.artalized/` that git already tracks."""
        try:
            return git_exclude.tracked_artalized_files(path)
        except git_exclude.GitExcludeError as exc:
            raise DeployerError("git ls-files", str(exc)) from exc

    def _run(
        self,
        argv: list[str],
        *,
        cwd: Path | None,
        command_label: str,
    ) -> None:
        try:
            completed = subprocess.run(
                argv,
                cwd=str(cwd) if cwd is not None else None,
                check=True,
                capture_output=True,
                text=True,
            )
        except FileNotFoundError as exc:
            raise DeployerError(command_label, f"executable not found: {exc}") from exc
        except subprocess.CalledProcessError as exc:
            raise DeployerError(command_label, exc.stderr or "") from exc

        # A succeeding command can still have something the operator must know:
        # `install-packs` reports on stderr unrequested changes such as a stale
        # first-party pack copy it removed. Discarding stderr on exit 0 would
        # make a server-driven install silently drop those reports, which a
        # CLI-driven install shows.
        warnings = completed.stderr.strip()
        if warnings:
            _logger.warning("%s reported:\n%s", command_label, warnings)
