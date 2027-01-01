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

"""The repair finding of a proven audit patch (REQ-PIPELINE-109).

`AuditPatchFindings.emit` writes the version 3 document that patch integration reads. It names the
stored replay comparisons as its proof and claims no watchdog recovery. The digest of the file is
stored on the patch, which ties the diff that is merged to the patch that was proven.

The document is built from stored rows and installed files alone, with no clock and no new id, so an
emission that is repeated after a failure writes the same bytes to the same path.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import sqlite3
import subprocess
from pathlib import Path

from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.patched_assets import patched_copy_directory, repair_finding_path
from artalized_pipeline.replay_executor import SIDE_B, replay_upstream_input

from .audit_patch import (
    EFFICIENCY_SCOPE,
    PATCH_PROVEN,
    REASON_DEFINITION_CHANGED,
    ROBUSTNESS_SCOPE,
    SAMPLE_COMPLETED,
)
from .audit_patch_nodes import (
    HELPER_KIND,
    SCRIPT_KIND,
    InstalledNode,
    InstalledNodeLocator,
    PatchableFile,
)
from .node_history import resolved_inputs
from .pack_resolution import pack_of_pipeline_path, referenced_packs
from .run_monitor import RunMonitorStore, known_record

FINDING_SCHEMA_VERSION = 3

_GIT_TIMEOUT_SECONDS = 10
_NO_NEWLINE_MARKER = "\n\\ No newline at end of file\n"
# What the engine adds to the output detail of a node the Agent Watchdog recovered.
_WATCHDOG_DETAIL_KEYS = (
    "recovered_by_watchdog",
    "watchdog_confidence",
    "patched_copy",
    "repair_finding",
)
_REASON_TEST_SHOWS_NO_DEFECT = (
    "the regression test passes on the installed files too, so it does not show the finding"
)


class AuditPatchFindingError(ValueError):
    """No finding can be written for the patch; the message is the reason."""


class AuditPatchFindings:
    """Writes the finding of a proven patch and records its path and digest on the patch."""

    def __init__(self, store: RunMonitorStore, nodes: InstalledNodeLocator, db_path: Path) -> None:
        self._store = store
        self._nodes = nodes
        self._blob_root = blob_root_for(db_path)

    def emit(self, patch_id: str) -> dict:
        """Write the finding of a proven patch; return the patch with its path and digest.

        Raises:
            AuditPatchFindingError: the patch is not proven, or what is installed or stored no
                longer matches its proof.
            InstalledNodeError: the pipeline is no longer registered, does not start as installed
                or lacks the node.
            OSError: a file cannot be read or written.
        """
        patch = known_record(self._store.get_audit_patch(patch_id))
        if patch["status"] != PATCH_PROVEN:
            raise AuditPatchFindingError(f"audit patch {patch_id} is {patch['status']}, not proven")
        shown_by = _execution_showing_the_finding(patch)
        installed = self._nodes.installed_node(patch["deep_audit_id"], shown_by)
        if installed.definition_hash != patch["judged_definition_hash"]:
            raise AuditPatchFindingError(REASON_DEFINITION_CHANGED)
        location = (installed.workspace_root, patch["author_run_id"], installed.node.id, patch_id)
        finding = self._document(patch, installed, shown_by, patched_copy_directory(*location))
        content = (json.dumps(finding, indent=2) + "\n").encode("utf-8")
        test = finding["regression_test"]
        if test is not None:
            _write_atomically(Path(test["absolute_path"]), test["content"].encode("utf-8"))
        path = repair_finding_path(*location)
        _write_atomically(path, content)
        return known_record(
            self._store.update_audit_patch(
                patch_id, finding_path=str(path), finding_digest=hashlib.sha256(content).hexdigest()
            )
        )

    def _document(
        self, patch: dict, installed: InstalledNode, node_run_id: str, patched_copy: Path
    ) -> dict:
        node = installed.node
        plan = known_record(self._store.get_audit_patch_plan(patch["plan_id"]))
        reason = next(
            finding["finding"]
            for finding in plan["plan"]["findings"]
            if finding["verdict_id"] == patch["verdict_id"]
        )
        comparisons = [
            known_record(self._store.get_replay_comparison(patch["project_id"], comparison_id))
            for comparison_id in patch["comparison_ids"]
        ]
        # The scope directory of the patch: it holds the patched copy, which has to stay flat and
        # free of other files, and the regression test beside it.
        repair_worktree = patched_copy.parent
        test, results, absent_reason = _regression_test(patch, node.id, repair_worktree)
        pack = pack_of_pipeline_path(installed.workspace_root, installed.pipeline_path)
        files = installed.patchable_files()
        with self._store.open_read_connection() as conn:
            execution = conn.execute(
                "SELECT * FROM node_runs WHERE id = ?", (node_run_id,)
            ).fetchone()
            finding = {
                "schema_version": FINDING_SCHEMA_VERSION,
                "created_at": max(comparison["completed_at"] for comparison in comparisons),
                "node": {
                    "pipeline_id": installed.config.id,
                    "node_id": node.id,
                    "node_type": node.type.value,
                    "run_id": execution["run_id"],
                    "pack": pack,
                },
                "failure": {"reason": reason},
                "failing_inputs": self._failing_inputs(conn, execution, installed),
                "compiled_node_diff": _compiled_node_diff(patch["patch"]["assets"], files),
                "regression_test": test,
                "regression_test_absent_reason": absent_reason,
                "rerun_proof": {
                    "regression_test_results": results,
                    "engine_patched_rerun": _patched_sample(conn, comparisons),
                    "replay": _replay_proof(patch, comparisons),
                },
                "pinned_revisions": {
                    "pack_revision": execution["pack_revision"],
                    **_integrating_pack_revisions(installed, pack),
                },
                "patched_copy": {
                    "path": str(patched_copy),
                    "replaced_files": sorted(patch["patch"]["assets"]),
                },
                "repair_worktree": str(repair_worktree),
                "attempt": {"number": 1, "max": 1},
            }
        if any(entry["kind"] == HELPER_KIND for entry in finding["compiled_node_diff"]):
            finding["helper_replay"] = _helper_replay(files)
        return finding

    def _failing_inputs(
        self, conn: sqlite3.Connection, execution: sqlite3.Row, installed: InstalledNode
    ) -> dict:
        """What the execution received and recorded, with secret inputs redacted."""
        inputs = resolved_inputs(conn, execution, self._blob_root) or {}
        recorded = resolve_blob_fields(
            self._blob_root, dict(execution), ("output", "output_detail")
        )
        return {
            "resolved_inputs": inputs,
            "stdin": replay_upstream_input(installed.node, inputs),
            "output": recorded["output"],
            "output_detail": _without_watchdog_claim(recorded["output_detail"]),
        }


def _execution_showing_the_finding(patch: dict) -> str:
    """The first execution whose original side shows the finding, else the first one.

    A regression test that decided the patch does not say which of its cases failed.
    """
    compared = patch["decision"]["executions"]
    scope = patch["scope"]

    def shows(entry: dict) -> bool:
        original, patched = entry["original"], entry["patched"]
        if scope == EFFICIENCY_SCOPE:
            shown = patched["median_tokens"] < original["median_tokens"]
        elif scope == ROBUSTNESS_SCOPE:
            shown = original["failed"] > 0
        else:
            shown = (original["verdict"] or {}).get("verdict") == "finding"
        return shown

    return next((entry for entry in compared if shows(entry)), compared[0])["node_run_id"]


def _without_watchdog_claim(output_detail: str | None) -> str | None:
    """The recorded detail without the marks of the source execution's own recovery."""
    try:
        detail = json.loads(output_detail or "null")
    except ValueError:
        detail = None
    if not isinstance(detail, dict) or not any(key in detail for key in _WATCHDOG_DETAIL_KEYS):
        return output_detail
    return json.dumps(
        {key: value for key, value in detail.items() if key not in _WATCHDOG_DETAIL_KEYS}
    )


def _compiled_node_diff(assets: dict[str, str], files: dict[str, PatchableFile]) -> list[dict]:
    entries = []
    for name, content in sorted(assets.items()):
        file = files.get(name)
        diff = _unified_diff(name, _installed_text(file), content) if file is not None else ""
        if file is None or not diff:
            raise AuditPatchFindingError(
                f"the installed {name} is no longer the file the patch was made against"
            )
        entry: dict[str, str | None] = {
            "file": name,
            "kind": file.kind,
            "installed_path": str(file.path),
            "diff": diff,
        }
        if file.kind == HELPER_KIND:
            entry["pack_path"] = file.pack_path
        entries.append(entry)
    return entries


def _installed_text(file: PatchableFile) -> str:
    # Bytes, not read_text: newline translation would change the diff.
    return file.path.read_bytes().decode("utf-8")


def _unified_diff(name: str, installed: str, patched: str) -> str:
    """The diff as git writes it, with the bare file name in its headers; empty when equal."""
    rows = difflib.unified_diff(_lines(installed), _lines(patched), fromfile=name, tofile=name)
    return "".join(row if row.endswith("\n") else row + _NO_NEWLINE_MARKER for row in rows)


def _lines(text: str) -> list[str]:
    """The lines with their newline; unlike `splitlines`, only a newline ends one."""
    lines = [f"{line}\n" for line in text.split("\n")]
    lines[-1] = lines[-1][:-1]
    return lines if lines[-1] else lines[:-1]


def _regression_test(
    patch: dict, node_id: str, directory: Path
) -> tuple[dict | None, dict | None, str | None]:
    """The test, its results and why there is none.

    Only a test that fails before the patch shows the defect; the consumer refuses any other.
    """
    authored = patch["patch"]
    content, results = authored.get("regression_test"), authored.get("results")
    if not content or not results:
        reason = authored.get("absent_reason") or "no regression test was made for the patch"
        return None, None, reason
    if results["installed"]["passed"]:
        return None, None, _REASON_TEST_SHOWS_NO_DEFECT
    # The owning repository keeps the test under this name, so two patches of a node differ.
    path = directory / f"test_regression_{node_id}_{patch['id'].rsplit('-', 1)[-1]}.py"
    test = {"path": path.name, "absolute_path": str(path), "content": content}
    return test, results, None


def _helper_replay(files: dict[str, PatchableFile]) -> dict:
    """The node's script and every helper it runs or imports, as installed."""
    wrapper = next(file for file in files.values() if file.kind == SCRIPT_KIND)
    return {
        "wrapper": {
            "file": wrapper.name,
            "installed_path": str(wrapper.path),
            "content": _installed_text(wrapper),
        },
        "helpers": [
            {
                "name": file.name,
                "pack_path": file.pack_path,
                "installed_path": str(file.path),
                "content": _installed_text(file),
            }
            for file in files.values()
            if file.kind == HELPER_KIND
        ],
    }


def _patched_sample(conn: sqlite3.Connection, comparisons: list[dict]) -> dict:
    """The first completed sample of the patched side, with its comparison as the record."""
    completed = (
        (comparison, sample["node_run_id"])
        for comparison in comparisons
        for sample in comparison["samples"]
        if sample["side"] == SIDE_B
        and sample["outcome"] == SAMPLE_COMPLETED
        and sample["node_run_id"] is not None
    )
    comparison, node_run_id = next(completed, (None, None))
    if comparison is None:
        raise AuditPatchFindingError("no patched sample of the replays completed")
    row = conn.execute("SELECT node_id FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
    return {
        "run_id": comparison["replay_run_id"],
        "node_id": row["node_id"],
        "node_run_id": node_run_id,
        "authoritative_record": f"node_replay_comparisons: {comparison['id']}",
    }


def _replay_proof(patch: dict, comparisons: list[dict]) -> dict:
    patched_hashes = {comparison["definition_hash_b"] for comparison in comparisons}
    if len(patched_hashes) != 1:
        raise AuditPatchFindingError("the replays of the patch ran different patched definitions")
    return {
        "patch_id": patch["id"],
        "comparison_ids": patch["comparison_ids"],
        "definition_hash_a": patch["judged_definition_hash"],
        "definition_hash_b": patched_hashes.pop(),
        "scope": patch["scope"],
    }


def _integrating_pack_revisions(
    installed: InstalledNode, pack: str | None
) -> dict[str, dict | None]:
    """The revisions a finding records under the name of the pack that integrates patches.

    The finding schema belongs to that pack. An ``<framework>-ops`` pack also requires the version
    of its framework, which this server does not know.
    """
    name = _integrating_pack(installed).replace("-", "_")
    if not name:
        return {}
    revisions: dict[str, dict | None] = {name: _integrating_pack_revision(installed, pack)}
    if name.endswith("_ops"):
        revisions[f"{name.removesuffix('_ops')}_version"] = None
    return revisions


def _integrating_pack(installed: InstalledNode) -> str:
    """The pack whose pipeline ``watchdog.integration`` names, or an empty string."""
    watchdog = installed.config.watchdog
    return watchdog.integration.partition(":")[0] if watchdog is not None else ""


def _integrating_pack_revision(installed: InstalledNode, pack: str | None) -> dict | None:
    """The commit and the pinned ref of the pack that integrates patches, for a node of that pack alone.

    The pack is the one whose pipeline the node's pipeline names in ``watchdog.integration``. Patch
    integration takes a value here as the sign that its own pack owns the node.
    """
    if pack is None or _integrating_pack(installed) != pack:
        return None
    pinned_ref = next(
        (
            referenced.ref
            for referenced in referenced_packs(installed.workspace_root)
            if referenced.name == pack
        ),
        None,
    )
    return {"commit": _head_commit(installed.pipeline_path.parent), "pinned_ref": pinned_ref}


def _head_commit(directory: Path) -> str | None:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=directory,
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return completed.stdout.strip() if completed.returncode == 0 else None


def _write_atomically(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    temporary.write_bytes(content)
    temporary.replace(path)
