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

"""Run-level control shared by every pipeline execution of one run (REQ-PIPELINE-126).

One run can span several pipeline executions: a ``pipeline`` node runs its callee
through a nested ``run_pipeline``. Two facts belong to the run, not to any one
execution, so they live in a context variable scoped to the outermost execution:

* **non-interactive** (AC-003) -- the run has no human, so a gate takes the
  ``non_interactive`` outcome it declares instead of asking;
* **ending** (AC-004) -- a node with ``ends_run:`` ended the run with a status and
  a message. A callee that declares an ending stops its own traversal, and the
  caller sees the ending right after the call node completes and stops too. A
  ``pipeline`` node that declares ``capture_ending`` takes the callee's ending out of
  the run (:func:`take_declared_run_ending`) and the caller continues (REQ-PIPELINE-135).

The branches of a parallel fan-out run at the same time, so each gets its own cell
(:func:`branch_control_scope`): an ending one branch declares must not stop a sibling
between two of its nodes. The run takes the branches' endings once all have returned
(:func:`join_branch_controls`).
"""

import contextlib
import contextvars
import functools
import inspect
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any, TypeVar, cast

from .models import RunEndConfig


class RunEndedFailure(Exception):
    """Raised by the outermost execution when a node ended the run ``failed``.

    The message is the node's resolved ``ends_run`` message, so the run's failure
    reason reads exactly what the node declared.
    """


@dataclass
class RunControlCell:
    """The run-level facts one execution, or one parallel branch of it, reads and sets."""

    non_interactive: bool = False
    ending: RunEndConfig | None = None


_active_cell: contextvars.ContextVar[RunControlCell | None] = contextvars.ContextVar(
    "run_control_cell", default=None
)

_Runner = TypeVar("_Runner", bound=Callable[..., Any])


@contextlib.contextmanager
def run_control_scope(non_interactive: bool) -> Iterator[None]:
    """Open the run-control scope of the outermost execution; a nested execution joins it."""
    if _active_cell.get() is not None:
        yield
        return
    token = _active_cell.set(RunControlCell(non_interactive=non_interactive))
    try:
        yield
    finally:
        _active_cell.reset(token)


@contextlib.contextmanager
def branch_control_scope() -> Iterator[RunControlCell | None]:
    """Give one parallel fan-out branch its own cell, starting from the run's current state.

    Yields the branch's cell for :func:`join_branch_controls`, or ``None`` outside a run.
    """
    parent = _active_cell.get()
    if parent is None:
        yield None
        return
    branch_cell = RunControlCell(non_interactive=parent.non_interactive, ending=parent.ending)
    token = _active_cell.set(branch_cell)
    try:
        yield branch_cell
    finally:
        _active_cell.reset(token)


def join_branch_controls(branch_cells: Iterable[RunControlCell | None]) -> None:
    """Carry the state of the finished branches to the run; the first ending in order wins."""
    parent = _active_cell.get()
    if parent is None:
        return
    for branch_cell in branch_cells:
        if branch_cell is None:
            continue
        parent.non_interactive = parent.non_interactive or branch_cell.non_interactive
        if parent.ending is None:
            parent.ending = branch_cell.ending


def with_run_control_scope(
    *, read_flag: Callable[[dict[str, Any]], bool]
) -> Callable[[_Runner], _Runner]:
    """Return a decorator running an entry point inside :func:`run_control_scope`.

    ``read_flag`` receives the entry point's bound arguments and returns whether
    the execution was launched non-interactive. The outermost execution opens the
    scope with it; a nested execution can only turn the run non-interactive, never
    interactive again.
    """

    def decorate(runner: _Runner) -> _Runner:
        signature = inspect.signature(runner)

        @functools.wraps(runner)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            bound = signature.bind(*args, **kwargs)
            bound.apply_defaults()
            non_interactive = read_flag(dict(bound.arguments))
            cell = _active_cell.get()
            if cell is not None:
                # A nested execution joins the run; one launched non-interactive (its caller
                # passed the flag as an input) makes the run non-interactive from here on.
                cell.non_interactive = cell.non_interactive or non_interactive
                return runner(*args, **kwargs)
            with run_control_scope(non_interactive):
                return runner(*args, **kwargs)

        return cast(_Runner, wrapped)

    return decorate


def run_is_non_interactive() -> bool:
    """Whether the active run has no human to ask."""
    cell = _active_cell.get()
    return cell is not None and cell.non_interactive


def declare_run_ending(status: str, message: str) -> None:
    """Record the ending the run takes; the first declared ending wins."""
    cell = _active_cell.get()
    if cell is not None and cell.ending is None:
        cell.ending = RunEndConfig(status=status, message=message)


def take_declared_run_ending(statuses: frozenset[str]) -> RunEndConfig | None:
    """Take the declared ending out of the run when its status is one of ``statuses``.

    A ``pipeline`` node that declares ``capture_ending`` calls this once its callee
    returned (REQ-PIPELINE-135 AC-001): the ending moves to the call node, the run
    carries none, and the caller's traversal continues. An ending whose status is not
    in ``statuses`` stays in the run and ends the whole run as before.
    """
    cell = _active_cell.get()
    if cell is None or cell.ending is None or cell.ending.status not in statuses:
        return None
    taken = cell.ending
    cell.ending = None
    return taken


def declared_run_ending() -> RunEndConfig | None:
    """Return the ending a node declared for the active run, or ``None``."""
    cell = _active_cell.get()
    return cell.ending if cell is not None else None
