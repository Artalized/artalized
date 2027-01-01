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

"""The server's side of `server.upgrade`: what may be installed, and the hand-over (REQ-PLATFORM-081).

The upgrade itself is the work of a supervisor outside this process, which the `artalized` command
beside the server starts. Here the attempt is marked, the supervisor started, and the marker taken
back when no supervisor takes it over in time. The API has checked the caller before.

The messages keep their shape across major versions of the public API: fields are only added.
"""

import logging
import shutil
import subprocess
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.update_advice import UpgradeBlocker
from artalized_pipeline.update_check import UpdateCheck
from artalized_pipeline.upgrade_state import (
    create_upgrade_marker,
    read_last_upgrade,
    read_upgrade_in_progress,
    withdraw_upgrade_marker,
)

from .run_start_gate import RunStartGate

__all__ = ["UpgradeRequest", "refuse_upgrade", "start_upgrade", "upgrade_error"]

_POLL_SECONDS = 0.1
#: The command prints its reason, which is safe to show, behind this; other output may not be safe.
_REASON_PREFIX = "error[upgrade_not_started]: "
_NOT_TAKEN_OVER = "the upgrade supervisor did not take over in time"

#: The blockers with a code of their own; every other one is `upgrade_unavailable`.
_BLOCKER_CODES = {
    UpgradeBlocker.UPGRADE_IN_PROGRESS: "upgrade_in_progress",
    UpgradeBlocker.UNKNOWN_API_MAJOR: "api_major_unknown",
}

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UpgradeRequest:
    """What the client asks for, as it came over the wire."""

    target_version: object
    client_public_api_major: object
    confirmed: bool


class _NotStartedError(Exception):
    """The supervisor was not started. The message is safe to show."""


def upgrade_error(code: str, message: str) -> dict:
    return {"type": "error", "code": code, "message": message}


def refuse_upgrade(check: UpdateCheck, request: UpgradeRequest) -> dict | None:
    """The error for a request that this server must not carry out, or None.

    The target must be the version that the check itself found: a version that only the client names
    is never installed.
    """
    refusal = None
    client_major = request.client_public_api_major
    if check.cannot_upgrade_reason is not None:
        refusal = upgrade_error(
            _BLOCKER_CODES.get(check.cannot_upgrade_reason, "upgrade_unavailable"),
            check.cannot_upgrade_message or "this server cannot upgrade itself",
        )
    elif request.target_version != check.newest_version:
        refusal = upgrade_error(
            "target_not_newest", f"the newest version for this server is {check.newest_version}"
        )
    # The type is compared too, because `True` equals 1.
    elif type(client_major) is not int or client_major != check.newest_public_api_major:
        refusal = upgrade_error(
            "api_major_mismatch",
            f"version {check.newest_version} serves public API major "
            f"{check.newest_public_api_major}, which this client does not use",
        )
    return refusal


def start_upgrade(
    check: UpdateCheck,
    *,
    confirmed: bool,
    active_runs: Callable[[], list[dict]],
    gate: RunStartGate,
    upgrade_directory: Path,
    command_directory: Path,
    take_over_seconds: float,
) -> dict:
    """Start the upgrade to the version that `check` found; returns the reply to the client.

    Blocks until the supervisor has taken over, for at most about `take_over_seconds`.
    """
    warning = None if confirmed else _warning(active_runs())
    if warning is not None:
        return warning
    attempt_id, target = uuid.uuid4().hex, str(check.newest_version)
    deadline = time.monotonic() + take_over_seconds
    try:
        # No run starts between the marker and the list, so the list is final.
        with gate.closing():
            if not create_upgrade_marker(
                upgrade_directory, attempt_id, target, check.running_version
            ):
                return upgrade_error("upgrade_in_progress", "an upgrade is already in progress")
            warning = None if confirmed else _warning(active_runs())
        if warning is not None:
            withdraw_upgrade_marker(upgrade_directory, attempt_id)
            return warning
        problem = _hand_over(attempt_id, target, upgrade_directory, command_directory, deadline)
    except OSError as error:
        problem = f"the upgrade records cannot be written ({type(error).__name__})"
    if problem is None:
        _logger.info("upgrade %s to %s started", attempt_id, target)
        reply = {
            "type": "server.upgrade_started",
            "attempt_id": attempt_id,
            "target_version": target,
        }
    else:
        _logger.warning("upgrade %s to %s not started: %s", attempt_id, target, problem)
        reply = upgrade_error(
            "upgrade_not_started",
            f"the upgrade did not start and nothing was installed: {problem}",
        )
    return reply


def _warning(active: list[dict]) -> dict | None:
    return {"type": "server.upgrade_warning", "running_pipelines": active} if active else None


def _hand_over(
    attempt_id: str, target: str, upgrade_directory: Path, command_directory: Path, deadline: float
) -> str | None:
    """Start the supervisor and wait until it owns the attempt; returns why it does not."""
    problem = _NOT_TAKEN_OVER
    try:
        _launch(attempt_id, target, command_directory, deadline)
        while not _taken_over(upgrade_directory, attempt_id) and time.monotonic() < deadline:
            time.sleep(_POLL_SECONDS)
    except _NotStartedError as error:
        problem = str(error)
    # Whoever changes the marker first wins, so a supervisor that is late finds nothing to do. One
    # that was first has the attempt, also when starting it was reported as failed.
    withdrawn = withdraw_upgrade_marker(upgrade_directory, attempt_id)
    return None if not withdrawn and _taken_over(upgrade_directory, attempt_id) else problem


def _launch(attempt_id: str, target: str, command_directory: Path, deadline: float) -> None:
    command = shutil.which("artalized", path=str(command_directory))
    if command is None:
        raise _NotStartedError("the artalized command of this server was not found")
    arguments = ["--attempt-id", attempt_id, "--target-version", target]
    try:
        completed = subprocess.run(
            [command, "server", "start-upgrade", *arguments],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=max(deadline - time.monotonic(), 0.1),
        )
    except subprocess.TimeoutExpired:
        raise _NotStartedError(_NOT_TAKEN_OVER) from None
    except OSError as error:
        raise _NotStartedError(
            f"the artalized command could not be run ({type(error).__name__})"
        ) from None
    if completed.returncode != 0:
        reasons = [
            line.removeprefix(_REASON_PREFIX)
            for line in completed.stderr.splitlines()
            if line.startswith(_REASON_PREFIX)
        ]
        raise _NotStartedError(
            reasons[0]
            if reasons
            else f"the artalized command ended with exit code {completed.returncode}"
        )


def _taken_over(upgrade_directory: Path, attempt_id: str) -> bool:
    """Whether the supervisor has the attempt, or has already ended it and left its result."""
    marker = read_upgrade_in_progress(upgrade_directory)
    if marker is not None and marker.attempt_id == attempt_id:
        return marker.claimed
    result = read_last_upgrade(upgrade_directory)
    return result is not None and result.attempt_id == attempt_id
