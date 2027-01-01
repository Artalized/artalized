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

"""The paid steps of an audit patch: what was started, what it cost, and the cap (REQ-PIPELINE-109).

Each patch row carries its steps. A step is recorded as `starting` before its launch and gets the
run and comparison ids right after it, so a restarted server knows which paid steps it may not
launch again. The approved cap covers every step of every patch of a plan.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from artalized_pipeline.identity import measured_token_usage

from .run_monitor import RunMonitorStore, known_record

AUTHOR_STEP = "author"
REPLAY_STEP = "replay"
JUDGE_STEP = "judge"
STEP_STARTING = "starting"
STEP_STARTED = "started"
STEP_DONE = "done"


def interrupted_reason(kind: str) -> str:
    """Why a step whose run was never recorded ends its patch: its start may have been paid for."""
    return (
        f"the server stopped while the {kind} step was being started, and a paid step is never "
        "started twice"
    )


def recorded_steps(patch: dict, kind: str) -> dict[str, dict]:
    """`{key: step}` of the steps of one kind that were started, by this server or an earlier one."""
    return {step["key"]: step for step in patch["steps"] if step["kind"] == kind}


class SpendCapReachedError(Exception):
    """The next paid step does not fit the approved cap; the message is the reason."""


def cap_reason(spent_tokens: int, kind: str, estimate_tokens: int, cap_tokens: int) -> str:
    return (
        f"spend cap reached: {spent_tokens} tokens are spent and the next {kind} step is estimated "
        f"at {estimate_tokens}, which exceeds the approved cap of {cap_tokens}"
    )


@dataclass(frozen=True)
class PlannedStep:
    """One paid step before its launch; `key` tells it apart from the patch's others of its kind."""

    kind: str
    key: str
    estimate_tokens: int


class AuditPatchLedger:
    """Records the steps on the patch rows and settles patches that go no further."""

    def __init__(self, store: RunMonitorStore) -> None:
        self._store = store

    def settle(self, patch_id: str, reason: str, **fields: object) -> None:
        """End a patch that goes no further: `not_patched` before its ingest, `unproven` after."""
        patch = known_record(self._store.get_audit_patch(patch_id))
        status = "not_patched" if patch["patch"] is None else "unproven"
        self._store.update_audit_patch(patch_id, status=status, reason=reason, **fields)

    def spent_tokens(self, plan_id: str) -> int:
        """What the plan's steps count toward its cap; a step that has not ended counts in full."""
        return sum(
            step["estimate_tokens"] if step["state"] != STEP_DONE else step["charged_tokens"]
            for patch in self._store.list_audit_patches(plan_id=plan_id)
            for step in patch["steps"]
        )

    def start(self, plan: dict, patch_id: str, steps: Sequence[PlannedStep]) -> int:
        """Record steps that are launched together as `starting`; return the cap left for them.

        Raises:
            SpendCapReachedError: the steps do not fit the cap; nothing is recorded.
        """
        cap_tokens = plan["approved_cap_tokens"]
        spent = self.spent_tokens(plan["id"])
        estimate = sum(step.estimate_tokens for step in steps)
        if spent + estimate > cap_tokens:
            raise SpendCapReachedError(cap_reason(spent, steps[0].kind, estimate, cap_tokens))
        self.record_starting(patch_id, steps)
        return cap_tokens - spent

    def record_starting(self, patch_id: str, steps: Sequence[PlannedStep]) -> None:
        recorded = known_record(self._store.get_audit_patch(patch_id))["steps"]
        entries = [
            {
                "kind": step.kind,
                "key": step.key,
                "state": STEP_STARTING,
                "run_id": None,
                "comparison_id": None,
                "estimate_tokens": step.estimate_tokens,
                "measured_tokens": None,
                "charged_tokens": None,
            }
            for step in steps
        ]
        self._store.update_audit_patch(patch_id, steps=[*recorded, *entries])

    def withdraw(self, patch_id: str, steps: Sequence[PlannedStep]) -> None:
        """Forget steps whose launch was refused before anything started; they cost nothing."""
        refused = {(step.kind, step.key) for step in steps}
        self._store.update_audit_patch(
            patch_id,
            steps=[
                step
                for step in known_record(self._store.get_audit_patch(patch_id))["steps"]
                if (step["kind"], step["key"]) not in refused
            ],
        )

    def launched(
        self,
        patch_id: str,
        steps: Sequence[PlannedStep],
        run_id: str,
        comparison_id: str | None = None,
        **fields: object,
    ) -> None:
        """Name the run of the launched steps; `fields` are written to the patch with them."""
        for_step = {"state": STEP_STARTED, "run_id": run_id, "comparison_id": comparison_id}
        self._update(patch_id, {(step.kind, step.key): for_step for step in steps}, fields)

    def ended(self, patch_id: str, step: PlannedStep, node_run_ids: Sequence[str]) -> None:
        """Replace a step's estimate by what the node runs that executed it cost.

        As in the engine's cap guard, a step whose whole spend was not measured counts with its
        estimate, or with what was measured when that is more. A step without a node run never
        started a session and costs nothing.
        """
        measured: int | None = None
        charged = 0
        if node_run_ids:
            measured, whole = self._measured(node_run_ids)
            charged = measured or 0
            if not whole:
                charged = max(charged, step.estimate_tokens)
        self._update(
            patch_id,
            {
                (step.kind, step.key): {
                    "state": STEP_DONE,
                    "measured_tokens": measured,
                    "charged_tokens": charged,
                }
            },
        )

    def _update(
        self, patch_id: str, changes: dict[tuple[str, str], dict], fields: dict | None = None
    ) -> None:
        steps = [
            {**step, **changes.get((step["kind"], step["key"]), {})}
            for step in known_record(self._store.get_audit_patch(patch_id))["steps"]
        ]
        self._store.update_audit_patch(patch_id, steps=steps, **(fields or {}))

    def _measured(self, node_run_ids: Sequence[str]) -> tuple[int | None, bool]:
        """The tokens the node runs reported (None for none), and whether that is all they spent."""
        with self._store.open_read_connection() as conn:
            usage = measured_token_usage(conn, node_run_ids)
        # A session the server's end interrupted leaves a node run without any usage row.
        return usage.tokens, usage.whole and usage.node_runs == len(node_run_ids)
