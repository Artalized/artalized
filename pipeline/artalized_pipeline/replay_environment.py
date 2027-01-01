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

"""Execution environments for a node replay (REQ-PIPELINE-108 D-3, D-5).

Every environment is a scratch directory that is removed on exit, whatever the
body does, and none of them writes the real checkout:

* `none`: a scratch clone of the checkout at the recorded commit with the
  recorded uncommitted diff applied.
* `workspace`: a throwaway `git worktree` at the recorded commit with the
  diff applied; the worktree is removed with `git worktree remove --force`
  and `git worktree prune`.
* `external`: the `none` scratch clone plus a serving route, recorded tool
  results or the `mock` binding profile. A replay never runs live external
  calls.

The isolated state database, `gh` stub and environment come from
`exercise_run.prepare_isolated_run`, the same mechanics an exercise run uses.
"""

import json
import re
import shutil
import subprocess
import tempfile
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from artalized_pipeline.exercise_run import (
    clone_workspace_isolated,
    prepare_isolated_run,
)
from artalized_pipeline.host_git import host_git_environment
from artalized_pipeline.models import SideEffects
from artalized_pipeline.replay_fidelity import (
    EXACT,
    ROUTE_MOCK,
    ROUTE_RECORDED,
    SUBSTITUTED,
    FidelityEntry,
)
from artalized_pipeline.replay_refusal import ReplayRefused

_GIT_TIMEOUT_SECONDS = 300
_SCRATCH_PREFIX = "replay-"


# ---------------------------------------------------------------------------
# Recorded external responses
# ---------------------------------------------------------------------------


class RecordedResponseUnavailable(Exception):
    """A sample asked for a tool result the recording does not hold.

    The replay never falls through to a live call: the sample ends instead.
    """


@dataclass(frozen=True)
class RecordedToolResult:
    """One tool or MCP call of the recorded invocation and what it returned."""

    tool_use_id: str
    tool_name: str
    tool_input: dict[str, Any]
    content: str
    is_error: bool


def _result_text(content: Any) -> str:
    text: str
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        text = "\n".join(block.get("text", "") for block in content if isinstance(block, dict))
    else:
        text = "" if content is None else json.dumps(content)
    return text


def extract_recorded_tool_results(
    transcripts: Sequence[dict[str, Any]],
) -> list[RecordedToolResult]:
    """Return the tool results held by the stream-json *transcripts* of an invocation, in order.

    Each entry of *transcripts* is a stored invocation transcript (the
    `invocation_transcript` snapshot part). A `tool_result` block is paired
    with the `tool_use` block that asked for it; one whose request is missing
    keeps an empty tool name.
    """
    requested: dict[str, tuple[str, dict[str, Any]]] = {}
    results: list[RecordedToolResult] = []
    for transcript in transcripts:
        for line in (transcript.get("transcript") or "").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            message = event.get("message") if isinstance(event, dict) else None
            blocks = message.get("content") if isinstance(message, dict) else None
            if not isinstance(blocks, list):
                continue
            for block in blocks:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "tool_use":
                    requested[block.get("id", "")] = (
                        block.get("name", ""),
                        block.get("input") or {},
                    )
                elif block.get("type") == "tool_result":
                    tool_use_id = block.get("tool_use_id", "")
                    name, tool_input = requested.get(tool_use_id, ("", {}))
                    results.append(
                        RecordedToolResult(
                            tool_use_id=tool_use_id,
                            tool_name=name,
                            tool_input=tool_input,
                            content=_result_text(block.get("content")),
                            is_error=bool(block.get("is_error")),
                        )
                    )
    return results


class RecordedResponder:
    """Serves recorded tool results back in place of live calls, each at most once."""

    def __init__(self, results: Sequence[RecordedToolResult]) -> None:
        self._pending = list(results)
        self.served: list[RecordedToolResult] = []

    @property
    def remaining(self) -> int:
        return len(self._pending)

    @property
    def pending(self) -> tuple[RecordedToolResult, ...]:
        """The results not yet served."""
        return tuple(self._pending)

    def serve(self, tool_name: str, tool_input: dict[str, Any] | None = None) -> RecordedToolResult:
        """Return the next unserved result for *tool_name* (and *tool_input* when given).

        Raises:
            RecordedResponseUnavailable: if the recording holds no such result.
        """
        for index, candidate in enumerate(self._pending):
            if candidate.tool_name == tool_name and (
                tool_input is None or candidate.tool_input == tool_input
            ):
                served = self._pending.pop(index)
                self.served.append(served)
                return served
        raise RecordedResponseUnavailable(
            f"no recorded result for tool '{tool_name}'; the replay never calls external tools live"
        )


def recorded_gh_responses(results: Sequence[RecordedToolResult]) -> list[dict[str, Any]]:
    """Canned `gh` stub answers for the recorded `gh` shell calls, so the scratch `gh` replays them.

    Only a `Bash` call whose command starts with `gh ` is bridged: the stub
    matches the argument text and answers with the recorded output. A call the
    stub has no answer for gets the stub's inert default, never a live call.
    """
    responses: list[dict[str, Any]] = []
    for result in results:
        command = str(result.tool_input.get("command", "")).strip()
        if result.tool_name == "Bash" and command.startswith("gh "):
            responses.append(
                {
                    "match": re.escape(command[len("gh ") :].strip()),
                    "stdout": result.content,
                    "exit": 1 if result.is_error else 0,
                }
            )
    return responses


@dataclass(frozen=True)
class ExternalServing:
    """How an `external` replay answers the node's external calls."""

    route: str
    responder: RecordedResponder | None = None
    binding_profile: str | None = None


# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplayEnvironment:
    """A prepared scratch environment a replay sample runs in."""

    mode: SideEffects
    scratch: Path
    workdir: Path
    db_path: Path
    environment: dict[str, str]
    workspace_fidelity: FidelityEntry
    external: ExternalServing | None = None


def _git(root: Path, *args: str, stdin: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args],
        cwd=root,
        env=host_git_environment(root),
        input=stdin,
        capture_output=True,
        text=True,
        timeout=_GIT_TIMEOUT_SECONDS,
        check=False,
    )


def _has_commit(root: Path, commit: str) -> bool:
    return _git(root, "cat-file", "-e", f"{commit}^{{commit}}").returncode == 0


def _apply_recorded_diff(workdir: Path, workspace_diff: str | None) -> None:
    """Apply the recorded uncommitted diff, or raise `workspace_diff_not_applicable`."""
    if workspace_diff:
        applied = _git(
            workdir, "apply", "--binary", "--whitespace=nowarn", "-", stdin=workspace_diff
        )
        if applied.returncode != 0:
            raise ReplayRefused(
                "workspace_diff_not_applicable",
                "the recorded uncommitted diff does not apply at the recorded commit: "
                f"{applied.stderr.strip()}",
            )


@contextmanager
def _scratch_directory(workspace_root: Path, scratch_root: Path | None) -> Iterator[Path]:
    parent = scratch_root if scratch_root is not None else workspace_root / ".temp" / "replay"
    parent.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix=_SCRATCH_PREFIX, dir=parent))
    try:
        yield scratch
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


@contextmanager
def none_environment(
    workspace_root: Path,
    execution_root_commit: str | None,
    workspace_diff: str | None,
    scratch_root: Path | None = None,
    gh_responses: Sequence[dict[str, Any]] = (),
) -> Iterator[ReplayEnvironment]:
    """A scratch clone of the checkout at the recorded commit with the recorded diff applied.

    A commit the clone does not hold is substituted by the clone's HEAD: the
    environment then applies no diff and reports the workspace `substituted`.
    `gh_responses` are the canned answers of the scratch `gh` stub.
    """
    with _scratch_directory(workspace_root, scratch_root) as scratch:
        try:
            repo = clone_workspace_isolated(workspace_root, scratch)
        except subprocess.CalledProcessError as error:
            raise ReplayRefused(
                "workspace_commit_unavailable",
                f"the workspace is not a git checkout that can be copied: {error.stderr.strip()}",
            ) from error
        fidelity = FidelityEntry(EXACT, "recorded commit with the recorded uncommitted diff")
        if execution_root_commit and _has_commit(repo, execution_root_commit):
            _git(repo, "checkout", "--quiet", "--detach", execution_root_commit)
            _apply_recorded_diff(repo, workspace_diff)
        elif execution_root_commit:
            fidelity = FidelityEntry(
                SUBSTITUTED,
                f"recorded commit {execution_root_commit} is not in the checkout; "
                "the scratch copy was taken from HEAD without the recorded diff",
            )
        isolated = prepare_isolated_run(workspace_root, repo, scratch, gh_responses)
        yield ReplayEnvironment(
            mode=SideEffects.NONE,
            scratch=scratch,
            workdir=repo,
            db_path=isolated.db_path,
            environment=isolated.environment,
            workspace_fidelity=fidelity,
        )


@contextmanager
def workspace_environment(
    workspace_root: Path,
    execution_root_commit: str | None,
    workspace_diff: str | None,
    scratch_root: Path | None = None,
) -> Iterator[ReplayEnvironment]:
    """A throwaway worktree at the recorded commit with the recorded diff applied.

    The worktree is removed on exit even when the body or the setup raises.

    Raises:
        ReplayRefused: `workspace_commit_unavailable` when the commit is unknown
            to the checkout, `workspace_diff_not_applicable` when the diff does
            not apply.
    """
    with _scratch_directory(workspace_root, scratch_root) as scratch:
        worktree = scratch / "wt"
        try:
            if not execution_root_commit or not _has_commit(workspace_root, execution_root_commit):
                raise ReplayRefused(
                    "workspace_commit_unavailable",
                    f"the recorded commit {execution_root_commit or '(none)'} is not in the checkout",
                )
            added = _git(
                workspace_root, "worktree", "add", "--detach", str(worktree), execution_root_commit
            )
            if added.returncode != 0:
                raise ReplayRefused(
                    "workspace_commit_unavailable",
                    f"cannot check out the recorded commit: {added.stderr.strip()}",
                )
            _apply_recorded_diff(worktree, workspace_diff)
            isolated = prepare_isolated_run(
                workspace_root,
                worktree,
                scratch,
                exclude_from_status=False,
                call_log=scratch / "gh-calls.jsonl",
            )
            yield ReplayEnvironment(
                mode=SideEffects.WORKSPACE,
                scratch=scratch,
                workdir=worktree,
                db_path=isolated.db_path,
                environment=isolated.environment,
                workspace_fidelity=FidelityEntry(
                    EXACT, "recorded commit with the recorded uncommitted diff"
                ),
            )
        finally:
            _git(workspace_root, "worktree", "remove", "--force", str(worktree))
            _git(workspace_root, "worktree", "prune")


@contextmanager
def external_environment(
    workspace_root: Path,
    execution_root_commit: str | None,
    workspace_diff: str | None,
    serving: ExternalServing,
    scratch_root: Path | None = None,
) -> Iterator[ReplayEnvironment]:
    """The `none` scratch clone plus the route that answers external calls."""
    gh_responses = (
        recorded_gh_responses(serving.responder.pending) if serving.responder is not None else ()
    )
    with none_environment(
        workspace_root, execution_root_commit, workspace_diff, scratch_root, gh_responses
    ) as scratch_environment:
        yield ReplayEnvironment(
            mode=SideEffects.EXTERNAL,
            scratch=scratch_environment.scratch,
            workdir=scratch_environment.workdir,
            db_path=scratch_environment.db_path,
            environment=scratch_environment.environment,
            workspace_fidelity=scratch_environment.workspace_fidelity,
            external=serving,
        )


def serving_for_route(
    route: str, recorded_results: Sequence[RecordedToolResult]
) -> ExternalServing:
    """Build the serving of a plan's external route (`recorded` or `mock`)."""
    serving: ExternalServing
    if route == ROUTE_RECORDED:
        serving = ExternalServing(ROUTE_RECORDED, responder=RecordedResponder(recorded_results))
    elif route == ROUTE_MOCK:
        serving = ExternalServing(ROUTE_MOCK, binding_profile="mock")
    else:
        raise ValueError(f"unknown external route: {route!r}")
    return serving
