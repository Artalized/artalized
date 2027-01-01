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

"""From a proven audit patch to its integration (REQ-PIPELINE-109).

`AuditPatchPublisher` writes the repair finding of each proven patch and offers it to the
repair-integration service, which owns the operator opt-in and the claim that keeps a finding from
being integrated twice. A finding that patch integration is certain to refuse is written but not
offered, because each refusal is escalated to a new requirement; the patch keeps the reason.

Nothing here changes a `proven` decision: what goes wrong is recorded beside it.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Sequence
from pathlib import Path

from .audit_patch_finding import AuditPatchFindings
from .audit_patch_nodes import HELPER_KIND, InstalledNodeLocator, newest_binding_profile
from .repair_integration import RepairFinding, generated_store_refusal
from .run_monitor import RunMonitorStore

_logger = logging.getLogger(__name__)

REASON_NO_INTEGRATION_NAMED = (
    "not integrated because the pipeline of the node names no integration pipeline "
    "(watchdog.integration)"
)
# Patch integration accepts a helper that lies directly in one of these pack directories.
_INTEGRATED_HELPER_DIRECTORIES = ("scripts", "scripts/shared")

OfferFinding = Callable[[RepairFinding], None]


class AuditPatchPublisher:
    """Writes the findings of proven patches and offers those that can be integrated."""

    def __init__(
        self,
        store: RunMonitorStore,
        nodes: InstalledNodeLocator,
        db_path: Path,
        offer: OfferFinding,
    ) -> None:
        self._store = store
        self._nodes = nodes
        self._findings = AuditPatchFindings(store, nodes, db_path)
        self._offer = offer

    async def publish(self, patches: Sequence[dict]) -> None:
        """Publish the proven patches that were not published yet; never raises.

        Every finding is written before the first one is offered: a merge can change installed
        files, and a finding is only written while they are the judged ones.
        """
        prepared = [await asyncio.to_thread(self._prepare, patch) for patch in patches]
        for finding in prepared:
            if finding is None:
                continue
            try:
                self._offer(finding)
            except Exception:  # noqa: BLE001 - an unclaimed finding is offered again on restart
                _logger.exception("Offering the finding %s failed", finding.finding_path)

    def _prepare(self, patch: dict) -> RepairFinding | None:
        """Write a patch's finding if it has none; return what to offer, or None."""
        try:
            return self._finding_to_offer(patch)
        except Exception as error:  # noqa: BLE001 - one patch never ends the others
            _logger.exception("Audit patch %s could not be published", patch["id"])
            self._record_failure(patch["id"], error)
            return None

    def _finding_to_offer(self, patch: dict) -> RepairFinding | None:
        written = patch["finding_path"] is not None
        if written and self._is_settled(patch):
            return None
        if not written:
            patch = self._findings.emit(patch["id"])
        text = Path(patch["finding_path"]).read_text(encoding="utf-8")
        node_run_ids = [entry["node_run_id"] for entry in patch["decision"]["executions"]]
        installed = self._nodes.installed_node(patch["deep_audit_id"], node_run_ids[0])
        watchdog = installed.config.watchdog
        integration = watchdog.integration if watchdog is not None else ""
        reason = _certain_refusal(installed.workspace_root, text)
        if reason is None and not integration:
            reason = REASON_NO_INTEGRATION_NAMED
        # Also clears the reason of an earlier emission that failed.
        self._store.update_audit_patch(patch["id"], integration_reason=reason)
        if reason is not None:
            return None
        sample = json.loads(text)["rerun_proof"]["engine_patched_rerun"]
        return RepairFinding(
            run_id=sample["run_id"],
            node_run_id=sample["node_run_id"],
            finding_path=patch["finding_path"],
            integration_pipeline=integration,
            binding_profile=newest_binding_profile(self._store, node_run_ids),
        )

    def _is_settled(self, patch: dict) -> bool:
        """Whether a written finding was offered already, or is known not to be offered."""
        return (
            patch["integration_reason"] is not None
            or self._store.get_repair_integration(patch["finding_path"]) is not None
        )

    def _record_failure(self, patch_id: str, error: Exception) -> None:
        try:
            self._store.update_audit_patch(
                patch_id, integration_reason=f"the repair finding was not published: {error}"
            )
        except Exception:  # noqa: BLE001 - the next server start tries again
            _logger.exception("The reason of audit patch %s was not recorded", patch_id)


def _certain_refusal(workspace_root: Path, finding_text: str) -> str | None:
    """Why patch integration would refuse the finding for certain, or None when it may accept it."""
    finding = json.loads(finding_text)
    outside = [
        entry["pack_path"]
        for entry in finding["compiled_node_diff"]
        if entry["kind"] == HELPER_KIND
        and Path(entry["pack_path"]).parent.as_posix() not in _INTEGRATED_HELPER_DIRECTORIES
    ]
    reason = None
    if finding["regression_test"] is None:
        reason = (
            "not integrated without a regression test that fails before the patch and passes "
            f"after it: {finding['regression_test_absent_reason']}"
        )
    elif outside:
        reason = (
            "not integrated because the patch changes a module outside scripts/ and "
            f"scripts/shared/: {', '.join(outside)}"
        )
    else:
        reason = generated_store_refusal(workspace_root, finding_text)
    return reason
