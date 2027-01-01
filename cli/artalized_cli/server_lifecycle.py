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

"""Shared request builder and response types for ``artalized server restart``.

Routing the subcommand through this module (mirroring ``artalized_cli.allowlist``)
keeps the wire format owned by one place, and tests import the builder directly.
"""

from dataclasses import dataclass

# Response-type tuple passed to ``ServerClient.request`` as ``expected_types``.
# Including ``"error"`` lets the same call resolve both the success envelope
# and the structured-rejection envelope (AC-008).
RESTART_RESPONSE_TYPES: tuple[str, ...] = (
    "admin_restart_initiated",
    "admin_restart_allowed",
    "restart_warning",
    "error",
)

SERVER_INFO_RESPONSE_TYPES: tuple[str, ...] = ("server.info", "error")

# How long ``artalized server restart`` waits for a restarted server to answer, and how often it
# asks. Matches the server's own restart-required timeout.
RESTART_DEADLINE_SECONDS: float = 30.0
RESTART_POLL_SECONDS: float = 0.5


@dataclass(frozen=True)
class ServerIdentity:
    """Which server process answered ``server.info``: its pid and when it started.

    A restart through a service manager changes ``pid``; an in-place re-exec keeps ``pid`` and
    moves ``started_at`` (seconds since the epoch) later.
    """

    pid: int
    started_at: float


@dataclass(frozen=True)
class RunningPipelineSummary:
    """One active run in the ``restart_warning`` payload's ``running_pipelines`` list.

    Surfaced to the admin so they can decide whether to confirm a restart that
    would interrupt active work. ``name`` mirrors the basename-without-extension
    convention used by the server's pipeline list responses.
    """

    pipeline_id: str
    name: str
    workspace_path: str
    #: Empty when the server is too old to name the run.
    run_id: str = ""


def build_restart_request(*, confirm: bool = False, check_only: bool = False) -> dict:
    """``check_only`` asks the server to evaluate the running-pipelines gate without restarting
    itself, for a caller that restarts the process through its service manager."""
    request: dict = {"type": "admin_restart", "confirm": confirm}
    if check_only:
        request["check_only"] = True
    return request


def build_server_info_request() -> dict:
    return {"type": "server.info"}


def parse_server_identity(payload: dict) -> ServerIdentity | None:
    """The answering server's identity, or None for an error reply or a server that predates
    the ``server_pid`` / ``server_started_at`` fields."""
    pid = payload.get("server_pid")
    started_at = payload.get("server_started_at")
    if payload.get("type") != "server.info":
        return None
    if isinstance(pid, bool) or not isinstance(pid, int):
        return None
    if isinstance(started_at, bool) or not isinstance(started_at, (int, float)):
        return None
    return ServerIdentity(pid=pid, started_at=float(started_at))


def parse_restart_warning(payload: dict) -> list[RunningPipelineSummary]:
    """Extract the ``running_pipelines`` array from a ``restart_warning``.

    The server emits one entry per active run, so a pipeline can appear more
    than once. Missing fields are tolerated (defaulted to empty
    strings) so a partial server response still renders.
    """
    raw_entries = payload.get("running_pipelines", []) or []
    summaries: list[RunningPipelineSummary] = []
    for raw in raw_entries:
        summaries.append(
            RunningPipelineSummary(
                pipeline_id=raw.get("pipeline_id", ""),
                name=raw.get("name", ""),
                workspace_path=raw.get("workspace_path", ""),
                run_id=raw.get("run_id", ""),
            )
        )
    return summaries


def format_running_pipelines(entries: list[RunningPipelineSummary]) -> str:
    """Render the warning body shown before the confirmation prompt.

    Plain text on purpose: the warning travels through stderr where ANSI styling
    cannot be relied on. One run per line, indented two spaces.
    """
    if not entries:
        return "  (no pipeline details reported)"
    lines: list[str] = []
    for entry in entries:
        label = entry.name or entry.pipeline_id or "<unknown>"
        suffix = f" [{entry.workspace_path}]" if entry.workspace_path else ""
        run = f" (run {entry.run_id})" if entry.run_id else ""
        lines.append(f"  - {label}{suffix}{run}")
    return "\n".join(lines)
