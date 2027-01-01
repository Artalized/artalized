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

"""What is known about a server upgrade that runs now, and about the last one that ended.

The upgrade replaces the server, so both live in files: `in-progress.json` marks a running attempt
and `last-result.json` holds how the last one ended. The server and `artalized server status` read
them here, the latter also while no server runs.

The server creates the marker; the upgrade supervisor takes it over, renews its deadline and removes
it. The supervisor cannot import this module (`artalized_cli/service/upgrade_supervisor.py` says
why), so it repeats the file names, the lock and the format.
"""

import json
import logging
import os
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

__all__ = [
    "IN_PROGRESS_FILE",
    "LAST_RESULT_FILE",
    "UPGRADE_DIRECTORY",
    "LOCK_FILE",
    "TAKE_OVER_SECONDS",
    "LastUpgrade",
    "UpgradeInProgress",
    "UpgradeOutcome",
    "create_upgrade_marker",
    "read_last_upgrade",
    "read_upgrade_in_progress",
    "upgrade_plan_path",
    "withdraw_upgrade_marker",
    "write_private_json",
]

#: Below the per-user `~/.artalized` directory.
UPGRADE_DIRECTORY = "upgrade"
IN_PROGRESS_FILE = "in-progress.json"
LAST_RESULT_FILE = "last-result.json"
#: Held for every change of the marker; the system releases it when its holder dies.
LOCK_FILE = "upgrade.lock"
#: How long the supervisor has to take over a new marker.
TAKE_OVER_SECONDS = 30.0
_REQUESTED_PHASE = "requested"
_PLAN_PREFIX = "plan-"

_logger = logging.getLogger(__name__)


class UpgradeOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    ROLLED_BACK = "rolled_back"
    ROLLBACK_FAILED = "rollback_failed"
    NOT_STARTED = "not_started"


@dataclass(frozen=True)
class UpgradeInProgress:
    """A running attempt. `deadline` (epoch seconds) is when a silent attempt counts as dead."""

    attempt_id: str
    target_version: str
    previous_version: str
    phase: str
    deadline: float
    claimed: bool


@dataclass(frozen=True)
class LastUpgrade:
    """How the last attempt ended. `manual_steps` are the way out when the rollback failed too."""

    attempt_id: str
    previous_version: str
    target_version: str
    outcome: UpgradeOutcome
    error: str | None
    rollback_error: str | None
    manual_steps: tuple[str, ...]
    finished_at: str


def read_upgrade_in_progress(directory: Path, now: float | None = None) -> UpgradeInProgress | None:
    """The attempt that runs now, or None. A marker past its deadline is of a dead attempt."""
    record = _read_record(directory / IN_PROGRESS_FILE)
    marker = None
    if record is not None:
        try:
            marker = UpgradeInProgress(
                attempt_id=_text(record["attempt_id"]),
                target_version=_text(record["target_version"]),
                previous_version=_text(record["previous_version"]),
                phase=_text(record["phase"]),
                deadline=float(record["deadline"]),
                claimed=record["claimed"] is True,
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            _logger.warning("ignored the malformed upgrade record %s", directory / IN_PROGRESS_FILE)
    current_time = time.time() if now is None else now
    return marker if marker is not None and marker.deadline > current_time else None


def read_last_upgrade(directory: Path) -> LastUpgrade | None:
    """How the last attempt ended, or None when there was none or its record cannot be read."""
    record = _read_record(directory / LAST_RESULT_FILE)
    result = None
    if record is not None:
        try:
            result = LastUpgrade(
                attempt_id=_text(record["attempt_id"]),
                previous_version=_text(record["previous_version"]),
                target_version=_text(record["target_version"]),
                outcome=UpgradeOutcome(record["outcome"]),
                error=_optional_text(record["error"]),
                rollback_error=_optional_text(record["rollback_error"]),
                manual_steps=tuple(_text(step) for step in record["manual_steps"]),
                finished_at=_text(record["finished_at"]),
            )
        except (KeyError, TypeError, ValueError):
            _logger.warning("ignored the malformed upgrade record %s", directory / LAST_RESULT_FILE)
    return result


def upgrade_plan_path(directory: Path, attempt_id: str) -> Path:
    """The supervisor's plan file. One per attempt, so a late supervisor finds only its own."""
    return directory / f"{_PLAN_PREFIX}{attempt_id}.json"


def write_private_json(path: Path, record: Mapping[str, object]) -> None:
    """Replace `path` in one step with a file that only its owner can read."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as file:
            json.dump(record, file)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def create_upgrade_marker(
    directory: Path,
    attempt_id: str,
    target_version: str,
    previous_version: str,
    now: float | None = None,
) -> bool:
    """Mark a new attempt that waits for its supervisor; False while another attempt runs.

    Plan files of dead attempts are removed, because they may hold index credentials.
    """
    current_time = time.time() if now is None else now
    with _locked(directory):
        created = read_upgrade_in_progress(directory, current_time) is None
        if created:
            for plan in directory.glob(f"{_PLAN_PREFIX}*.json"):
                plan.unlink(missing_ok=True)
            write_private_json(
                directory / IN_PROGRESS_FILE,
                {
                    "attempt_id": attempt_id,
                    "target_version": target_version,
                    "previous_version": previous_version,
                    "phase": _REQUESTED_PHASE,
                    "deadline": current_time + TAKE_OVER_SECONDS,
                    "claimed": False,
                },
            )
    return created


def withdraw_upgrade_marker(directory: Path, attempt_id: str) -> bool:
    """Take back a marker that no supervisor took over, with its plan file.

    True means that this attempt can no longer start. False means that the supervisor was first: it
    runs, or it has already ended and left its result.
    """
    withdrawn = False
    with _locked(directory):
        record = _read_record(directory / IN_PROGRESS_FILE) or {}
        if record.get("attempt_id") == attempt_id and record.get("claimed") is not True:
            (directory / IN_PROGRESS_FILE).unlink()
            upgrade_plan_path(directory, attempt_id).unlink(missing_ok=True)
            withdrawn = True
    return withdrawn


@contextmanager
def _locked(directory: Path) -> Iterator[None]:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / LOCK_FILE).open("a") as file:
        if sys.platform == "win32":
            import msvcrt

            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(file, fcntl.LOCK_EX)
        try:
            yield
        finally:
            if sys.platform == "win32":
                file.seek(0)
                msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
            # Elsewhere closing the file releases the lock.


def _read_record(path: Path) -> dict | None:
    record = None
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        pass
    except (OSError, ValueError, RecursionError) as error:
        _logger.warning("cannot read the upgrade record %s (%s)", path, type(error).__name__)
    return record if isinstance(record, dict) else None


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("a text is expected")
    return value


def _optional_text(value: object) -> str | None:
    return None if value is None else _text(value)
