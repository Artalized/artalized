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

"""Failure-context assembly and helper launch behind `runs.fix` (REQ-PLATFORM-083).

A person asks for help with a run that ended `failed`. This module decides whether the
request is allowed (`prepare`), assembles what the helper needs to explain the failure
(node id and type, recorded incidents, captured output, exit code, the run's input values,
the pipeline YAML and the node's script) into a workspace file, and starts the registered
`artalized/run-fix-helper` pipeline as a run of its own through `activate_for_trigger`,
the way the run auditor is started, so the helper's tokens stay off the failed run.

The context is handed over as a file, never as a pipeline input value: a script node gets
no environment variable for a resolved input over 16 KiB (REQ-BUG-032).
"""

from __future__ import annotations

import asyncio
import json
import logging
import tempfile
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.replay_executor import compute_replay_definition_hashes

from .pack_resolution import (
    pack_of_pipeline_path,
    pipeline_yaml_path,
    resolve_pack_file,
)
from .registry import PipelineNotFoundError, PipelineRegistry
from .run_monitor import RunMonitorStore

logger = logging.getLogger(__name__)

HELPER_PIPELINE_CONFIG = "artalized:pipelines/run-fix-helper.yaml"
HELPER_PACK = "artalized"
HELPER_BINDING_STEM = "run-fix-helper"

CODE_INVALID_STATUS = "invalid_status"
CODE_NODE_NOT_FAILED = "node_not_failed"
CODE_NODE_REQUIRED = "node_required"
CODE_HELPER_NOT_OFFERED = "helper_not_offered"
CODE_HELPER_UNAVAILABLE = "helper_unavailable"
CODE_NOT_FOUND = "not_found"

_INCIDENT_FIELDS = ("failure_signature", "failure_reason", "suggested_fix", "output_detail")


class RunFixRefusal(Exception):
    """A `runs.fix` request that is refused; no helper run is created."""

    def __init__(self, code: str, message: str, **extra: object) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.extra = extra

    def to_frame(self) -> dict:
        """The wire error frame for this refusal."""
        return {"type": "error", "code": self.code, "message": self.message, **self.extra}


def failure_context_file(workspace: Path, failed_run_id: str) -> Path:
    """Where the failure context of one failed run is handed to the helper pipeline.

    Under the workspace, so the sandboxed script that reads it can reach it.
    """
    return workspace / ".artalized" / "run-fix" / f"{failed_run_id}.context.json"


@dataclass
class FixPlan:
    """What a validated request needs to start: the failed run's facts and the helper record."""

    run: dict
    node_id: str
    node_run: dict
    helper_pipeline_id: str
    helper_config: str
    workspace_path: str
    context: dict = field(default_factory=dict)


def _display_node_id(node_run: dict) -> str:
    return node_run.get("short_id") or node_run["node_id"]


def _failed_node_runs(run: dict) -> list[dict]:
    """The latest failed node run of each distinct failed node, in start order."""
    latest: dict[str, dict] = {}
    for node_run in run.get("node_runs", []):
        if node_run.get("status") == "failed":
            latest[_display_node_id(node_run)] = node_run
    return list(latest.values())


def _exit_code(node_run: dict) -> int | None:
    """The failed process's exit code, or ``None`` when the node run records none.

    The engine records it in the node run's structured failure diagnostic.
    """
    diagnostic = node_run.get("failure_diagnostic")
    if isinstance(diagnostic, str) and diagnostic:
        try:
            diagnostic = json.loads(diagnostic)
        except ValueError:
            diagnostic = None
    exit_code = diagnostic.get("exit_code") if isinstance(diagnostic, dict) else None
    return exit_code if isinstance(exit_code, int) and not isinstance(exit_code, bool) else None


class RunFixHelper:
    """Validates `runs.fix` requests, assembles the failure context and starts the helper."""

    def __init__(
        self,
        monitor: RunMonitorStore,
        registry: PipelineRegistry,
        start_run: Callable[..., Coroutine[Any, Any, object]],
    ) -> None:
        self._monitor = monitor
        self._registry = registry
        self._start_run = start_run
        self._tasks: set[asyncio.Task] = set()

    def prepare(self, project_id: str, run_id: str, node_id: str | None) -> FixPlan:
        """Return the plan for a request, or raise `RunFixRefusal`. Creates nothing."""
        run = self._monitor.get_run_with_node_runs(run_id, project_id)
        if run is None:
            raise RunFixRefusal(CODE_NOT_FOUND, f"Run not found: {run_id!r}")
        try:
            record = self._registry.get(run["pipeline_id"])
        except PipelineNotFoundError as error:
            raise RunFixRefusal(
                CODE_NOT_FOUND, f"Pipeline not found: {run['pipeline_id']}"
            ) from error
        if record.pipeline_config == HELPER_PIPELINE_CONFIG:
            raise RunFixRefusal(
                CODE_HELPER_NOT_OFFERED, "A run of the run-fix helper is not offered the helper"
            )
        if run["status"] != "failed":
            raise RunFixRefusal(
                CODE_INVALID_STATUS,
                f"Run {run_id} is {run['status']!r}; only a failed run can be fixed",
            )
        node_run = self._select_node(run, node_id)
        helper = self._helper_record(record.workspace_path, project_id)
        return FixPlan(
            run=run,
            node_id=_display_node_id(node_run),
            node_run=node_run,
            helper_pipeline_id=helper.id,
            helper_config=helper.pipeline_config,
            workspace_path=record.workspace_path,
        )

    @staticmethod
    def _select_node(run: dict, node_id: str | None) -> dict:
        failed = _failed_node_runs(run)
        if node_id:
            chosen = next((entry for entry in failed if _display_node_id(entry) == node_id), None)
            if chosen is None:
                raise RunFixRefusal(
                    CODE_NODE_NOT_FAILED, f"Node {node_id!r} did not fail in this run"
                )
            return chosen
        if len(failed) != 1:
            names = [_display_node_id(entry) for entry in failed]
            raise RunFixRefusal(
                CODE_NODE_REQUIRED,
                "Name the node to fix: this run has "
                + ("no failed node" if not names else f"{len(names)} failed nodes"),
                failed_nodes=names,
            )
        return failed[0]

    def _helper_record(self, workspace_path: str, project_id: str):
        candidates = [
            record
            for record in self._registry.list_by_workspace(workspace_path)
            if record.pipeline_config == HELPER_PIPELINE_CONFIG
            and not record.retired
            and not record.quarantined
        ]
        if not candidates:
            raise RunFixRefusal(
                CODE_HELPER_UNAVAILABLE,
                "The artalized/run-fix-helper pipeline is not registered in this workspace. Add it with "
                f"`artalized pack register --project {project_id} --pack artalized`, then retry",
            )
        return candidates[0]

    def assemble_context(self, plan: FixPlan) -> dict:
        """The evidence the helper reasons over, for the failed node of the plan's run."""
        run, node_run = plan.run, plan.node_run
        workspace = Path(plan.workspace_path)
        record = self._registry.get(run["pipeline_id"])
        yaml_path = pipeline_yaml_path(workspace, record.pipeline_config)
        node_type, script_path, script_pack_owned, hash_differs = self._node_facts(
            workspace, yaml_path, plan.node_id, node_run
        )
        incidents = [
            {name: incident.get(name) for name in _INCIDENT_FIELDS}
            for incident in self._monitor.list_incidents(run_id=run["id"], include_sub_runs=True)
            if incident.get("node_id") == plan.node_id
        ]
        return {
            "failed_run_id": run["id"],
            "node_id": plan.node_id,
            "node_type": node_type,
            "failure_reason": node_run.get("failure_reason"),
            "incidents": incidents,
            "output": node_run.get("output"),
            "output_detail": node_run.get("output_detail"),
            "exit_code": _exit_code(node_run),
            "run_inputs": _run_inputs(run),
            "pipeline": {
                "config": record.pipeline_config,
                "path": str(yaml_path),
                "first_party_pack": ":" in record.pipeline_config,
                "yaml": _read_text(yaml_path),
            },
            "script": {
                "path": str(script_path) if script_path else None,
                "first_party_pack": script_pack_owned,
                "text": _read_text(script_path) if script_path else None,
            },
            "definition_hash_differs": hash_differs,
        }

    def _node_facts(
        self, workspace: Path, yaml_path: Path, node_id: str, node_run: dict
    ) -> tuple[str | None, Path | None, bool, bool]:
        """Node type, resolved script, whether the script is pack-owned, and the hash flag."""
        try:
            config = validate_pipeline_startup(workspace, yaml_path)
        except PipelineStartupError:
            return None, None, False, False
        node = next((candidate for candidate in config.nodes if candidate.id == node_id), None)
        if node is None:
            return None, None, False, False
        script_path, pack_owned = None, False
        if node.script:
            own = workspace / node.script
            if own.is_file():
                script_path = own
            else:
                pack = pack_of_pipeline_path(workspace, yaml_path)
                found = resolve_pack_file(workspace, pack, node.script) if pack else None
                script_path, pack_owned = found, found is not None
        return (
            getattr(node.type, "value", str(node.type)),
            script_path,
            pack_owned,
            self._hash_differs(workspace, yaml_path, config, node, node_run),
        )

    @staticmethod
    def _hash_differs(workspace, yaml_path, config, node, node_run: dict) -> bool:
        recorded = node_run.get("definition_hash")
        differs = False
        if recorded:
            try:
                with tempfile.TemporaryDirectory(prefix="run-fix-hash-") as scratch:
                    current, _ = compute_replay_definition_hashes(
                        workspace, yaml_path, config, node, None, Path(scratch)
                    )
                differs = current != recorded
            except Exception:  # the flag is advisory; never block the helper on it
                logger.warning("definition hash comparison failed", exc_info=True)
        return differs

    async def shutdown(self) -> None:
        """Cancel and await every helper run this instance started, at server shutdown."""
        pending = list(self._tasks)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    async def launch(self, plan: FixPlan, binding_profile: str | None = None) -> str:
        """Write the context file and start the helper run; return its run id."""
        workspace = Path(plan.workspace_path)
        context = await asyncio.to_thread(self.assemble_context, plan)
        context_file = failure_context_file(workspace, plan.run["id"])
        await asyncio.to_thread(_write_json, context_file, context)
        profile = _supported_profile(workspace, binding_profile or plan.run.get("binding_profile"))
        try:
            helper_run_id = await asyncio.to_thread(
                self._monitor.activate_for_trigger,
                pipeline_id=plan.helper_pipeline_id,
                workspace_path=plan.workspace_path,
                pipeline_config=plan.helper_config,
                trigger_source="api",
                inputs={
                    "failure_context_file": str(context_file),
                    "failed_run_id": plan.run["id"],
                    "node_id": plan.node_id,
                },
                binding_profile=profile,
            )
        except ConcurrencyKeyRefusal as refusal:
            raise RunFixRefusal(
                CODE_HELPER_UNAVAILABLE, f"The helper run was refused: {refusal}"
            ) from refusal
        if helper_run_id is None:
            raise RunFixRefusal(
                CODE_HELPER_UNAVAILABLE, "The helper run was dropped by the concurrency cap"
            )
        task = asyncio.get_running_loop().create_task(
            self._start_run(plan.helper_pipeline_id, run_id=helper_run_id, binding_profile=profile)
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return helper_run_id


def _supported_profile(workspace: Path, profile: str | None) -> str | None:
    """The failed run's profile when the helper pack ships a binding for it."""
    supported = None
    if profile and resolve_pack_file(
        workspace, HELPER_PACK, "bindings", f"{HELPER_BINDING_STEM}.{profile}.binding.yaml"
    ):
        supported = profile
    return supported


def _run_inputs(run: dict) -> dict:
    metadata = run.get("trigger_metadata")
    parsed: object = None
    if isinstance(metadata, str) and metadata:
        try:
            parsed = json.loads(metadata)
        except ValueError:
            parsed = None
    elif isinstance(metadata, dict):
        parsed = metadata
    return parsed if isinstance(parsed, dict) else {}


def _read_text(path: Path | None) -> str | None:
    text = None
    if path is not None and path.is_file():
        text = path.read_text(encoding="utf-8", errors="replace")
    return text


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
