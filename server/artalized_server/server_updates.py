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

"""The server's side of `update.check` and the entry to `server.upgrade` (REQ-PLATFORM-081).

The check itself lives in `artalized_pipeline.update_check`, which `artalized server status` calls
too. This module adds what only the server knows (its running version, its settings files and
whether its process is the registered service), what the upgrade records say, and the one rule of
its own: only the owner can upgrade. An upgrade starts from a fresh check of the same kind;
`server_upgrade` does the rest.

The reply keeps its shape across major versions of the public API: fields are only added.
"""

import asyncio
import json
import logging
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.update_check import UpdateCheck, check_for_updates
from artalized_pipeline.upgrade_state import (
    TAKE_OVER_SECONDS,
    LastUpgrade,
    UpgradeInProgress,
    read_last_upgrade,
    read_upgrade_in_progress,
)

from .public_api import PUBLIC_API_MAJOR
from .run_start_gate import RunStartGate
from .server_upgrade import UpgradeRequest, refuse_upgrade, start_upgrade

__all__ = ["ServerUpdates", "runs_as_registered_service"]

#: Shorter than the check's own default: a dialog waits for the answer.
CHECK_TIMEOUT_SECONDS = 3.0
#: For the `artalized` command, which starts an interpreter and asks the service manager.
COMMAND_TIMEOUT_SECONDS = 5.0

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Findings:
    check: UpdateCheck
    in_progress: UpgradeInProgress | None
    last_upgrade: LastUpgrade | None


class ServerUpdates:
    """Answers `update.check` and `server.upgrade` for one server process.

    `running_version` is the version this process started with; the installed one can be newer.
    `settings_files` are the files that can switch the check off, also when they do not exist.
    `command_directory` holds the `artalized` command installed with this server.
    `take_over_seconds` is how long the supervisor of an upgrade has to take over.
    """

    def __init__(
        self,
        *,
        running_version: str,
        settings_files: Iterable[Path],
        upgrade_directory: Path,
        command_directory: Path | None = None,
        check: Callable[..., UpdateCheck] = check_for_updates,
        take_over_seconds: float = TAKE_OVER_SECONDS,
    ) -> None:
        self._running_version = running_version
        self._settings_files = tuple(settings_files)
        self._upgrade_directory = upgrade_directory
        self._command_directory = command_directory or Path(sys.executable).parent
        self._check = check
        self._take_over_seconds = take_over_seconds
        self._pending: asyncio.Task[_Findings] | None = None
        self._run_start_gate = RunStartGate(upgrade_directory)

    @property
    def run_start_gate(self) -> RunStartGate:
        """The gate an upgrade of this server closes; its run store must use this one."""
        return self._run_start_gate

    async def reply(self, *, may_upgrade: bool) -> dict:
        """The `update.check_ok` message for a caller who may, or may not, upgrade this server."""
        return _render(await self._shared_findings(), may_upgrade)

    async def upgrade(self, request: UpgradeRequest, active_runs: Callable[[], list[dict]]) -> dict:
        """Start the upgrade that the owner asks for, or say why not; returns the reply."""
        check = (await self._shared_findings()).check
        refusal = refuse_upgrade(check, request)
        if refusal is not None:
            return refusal
        return await asyncio.to_thread(
            start_upgrade,
            check,
            confirmed=request.confirmed,
            active_runs=active_runs,
            gate=self._run_start_gate,
            upgrade_directory=self._upgrade_directory,
            command_directory=self._command_directory,
            take_over_seconds=self._take_over_seconds,
        )

    async def _shared_findings(self) -> _Findings:
        """The findings of one check.

        Callers that ask while a check runs share it, so no number of them can fill the thread
        pool or flood the package index.
        """
        if self._pending is None or self._pending.done():
            self._pending = asyncio.create_task(asyncio.to_thread(self._find))
        # Shielded: a caller that disconnects must not cancel the check of the others.
        return await asyncio.shield(self._pending)

    def _find(self) -> _Findings:
        in_progress = read_upgrade_in_progress(self._upgrade_directory)
        check = self._check(
            self._running_version,
            settings_files=self._settings_files,
            registered_service=runs_as_registered_service(os.getpid(), self._command_directory),
            upgrade_in_progress=in_progress is not None,
            timeout_seconds=CHECK_TIMEOUT_SECONDS,
        )
        return _Findings(check, in_progress, read_last_upgrade(self._upgrade_directory))


def runs_as_registered_service(
    pid: int, command_directory: Path, timeout_seconds: float = COMMAND_TIMEOUT_SECONDS
) -> bool:
    """Whether process `pid` is the registered service, as the installed `artalized` command says.

    The service managers live in the CLI package, which the server does not import. Without the
    command, or without a clear answer from it, the process counts as not registered.
    """
    command = shutil.which("artalized", path=str(command_directory))
    if command is None:
        return False
    try:
        completed = subprocess.run(
            [command, "server", "registered-service", "--pid", str(pid)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=timeout_seconds,
            check=True,
        )
        answer = json.loads(completed.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        _logger.warning(
            "update check: cannot tell whether this server is the registered service (%s)",
            type(error).__name__,
        )
        answer = None
    return isinstance(answer, dict) and answer.get("registered_service") is True


def _render(findings: _Findings, may_upgrade: bool) -> dict:
    check, in_progress, last_upgrade = findings.check, findings.in_progress, findings.last_upgrade
    if check.switched_off:
        state = "disabled"
    elif check.unavailable_reason is not None:
        state = "unavailable"
    else:
        state = "ok"
    reason, message = check.cannot_upgrade_reason, check.cannot_upgrade_message
    if not may_upgrade:
        reason, message = "not_owner", "only the owner of this server can upgrade it"
    return {
        "type": "update.check_ok",
        "check": state,
        "unavailable_reason": check.unavailable_reason,
        "running_version": check.running_version,
        "running_public_api_major": PUBLIC_API_MAJOR,
        "newest_version": check.newest_version,
        "newest_public_api_major": check.newest_public_api_major,
        "newest_public_api_major_reason": check.newest_public_api_major_reason,
        "install_method": check.install_method,
        "can_upgrade": check.can_upgrade and may_upgrade,
        "cannot_upgrade_reason": reason,
        "cannot_upgrade_message": message,
        "manual_steps": list(check.manual_steps),
        "upgrade_in_progress": None
        if in_progress is None
        else {
            "attempt_id": in_progress.attempt_id,
            "target_version": in_progress.target_version,
            "phase": in_progress.phase,
        },
        "last_upgrade": None
        if last_upgrade is None
        else {
            "attempt_id": last_upgrade.attempt_id,
            "previous_version": last_upgrade.previous_version,
            "target_version": last_upgrade.target_version,
            "outcome": last_upgrade.outcome,
            "error": last_upgrade.error,
            "rollback_error": last_upgrade.rollback_error,
            "manual_steps": list(last_upgrade.manual_steps),
            "finished_at": last_upgrade.finished_at,
        },
    }
