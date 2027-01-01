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

"""Autonomous-mode patch application to a CURRENTLY-RUNNING target node.

REQ-PLATFORM-030 AC-005 (running-node case): "for a currently-running node,
use REQ-PIPELINE-073's pause/restart capability". This module is an
independent, from-scratch implementation of the same pause -> patch -> resume
sequence `server/artalized_server/api.py`'s `_handle_debug_pause_node` /
`_handle_debug_patch_and_resume` WebSocket handlers already implement and
ship (PR #378, REQ-PIPELINE-073) — deliberately NOT refactored out of
`api.py` into a shared helper, to avoid any risk of regressing that already
shipped, fully-tested code path. The two implementations are expected to stay
behaviorally equivalent (same SIGSTOP/persist/merge/SIGCONT/persist sequence,
same `paused_nodes` row shape, same config-only patch scope enforced via
`patch_guard.py`); this one is invoked from the MCP tool handler
(`mcp.py`), which has no WebSocket connection to hand a WS-shaped reply
through, so it returns a plain result dict instead of calling `_send`.

AM-002 semantics (recorded in REQ-PIPELINE-073's spec Amendments, and
inherited here unchanged): SIGSTOP/SIGCONT freezes and resumes an
already-forked OS process with no facility to inject new argv/env into it.
The patched config is therefore observable via the paused-node record (while
paused) and takes effect on any subsequent re-execution of the node — it does
NOT alter the in-flight process's current invocation.
"""

import json
import logging
import os
import signal
from pathlib import Path

import yaml

from .config_root import is_within_workspace_or_config_root, resolve_logical_config_path
from .patch_guard import disallowed_patch_fields
from .registry import PipelineNotFoundError, PipelineRegistry
from .run_monitor import RunMonitorStore
from .state import utcnow
from .store import SQLiteStateStore

_logger = logging.getLogger(__name__)

# Pause-state record schema version (mirrors `WebSocketAPI._PAUSE_STATE_SCHEMA_VERSION`
# in `api.py` — both writers of `paused_nodes` rows use the same value so a
# reader never has to distinguish which path produced a given row).
_PAUSE_STATE_SCHEMA_VERSION = 1


class NodeNotRunningError(Exception):
    """The target node is not currently in `running` status."""

    def __init__(self, status: str) -> None:
        self.status = status
        super().__init__(f"node is not running (status={status!r})")


class NoLiveProcessError(Exception):
    """The node's recorded pid has no live OS process to signal."""


class DisallowedPatchFieldsError(Exception):
    """The patch carries a field outside the monitor's allowlist."""

    def __init__(self, fields: list[str]) -> None:
        self.fields = fields
        super().__init__(f"patch carries disallowed field(s): {fields}")


def _resolve_live_node_config(
    run_monitor: RunMonitorStore, db_path: Path, node_run_id: str, node_id: str
) -> dict:
    """Re-read one node's own mapping from its pipeline's current YAML.

    Independent counterpart to `api.py::_resolve_live_node_config_for_pipeline`
    — same approach (re-read the live YAML rather than trust a stale
    snapshot), reimplemented here per this module's own no-shared-refactor
    design decision (see module docstring).
    """
    pipeline_id = run_monitor.get_pipeline_id_for_node_run(node_run_id)
    if pipeline_id is None:
        return {}
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        try:
            record = PipelineRegistry(store).get(pipeline_id)
        except PipelineNotFoundError:
            return {}
    finally:
        store.close()
    workspace_root = Path(record.workspace_path).resolve()
    yaml_path = resolve_logical_config_path(workspace_root, record.pipeline_config).resolve()
    if not is_within_workspace_or_config_root(yaml_path, workspace_root):
        return {}
    try:
        content = yaml_path.read_text(encoding="utf-8")
    except OSError:
        return {}
    try:
        raw = yaml.safe_load(content)
    except yaml.YAMLError:
        return {}
    nodes_map = ((raw or {}).get("pipeline") or {}).get("nodes")
    if not isinstance(nodes_map, dict):
        return {}
    node_config = nodes_map.get(node_id)
    return node_config if isinstance(node_config, dict) else {}


def pause_patch_resume_running_node(
    run_monitor: RunMonitorStore,
    db_path: Path,
    node_run_id: str,
    patch: dict,
) -> dict:
    """Pause, patch, and resume a currently-running target node.

    Raises `NodeNotRunningError` when the node is not in `running` status,
    `NoLiveProcessError` when its recorded pid has no live process to signal,
    and `DisallowedPatchFieldsError` when `patch` carries a field outside
    `patch_guard.MONITOR_PATCHABLE_FIELDS`. On success returns
    `{"node_run_id", "run_id", "status": "running", "config"}` — the merged
    config now observable for this node run.
    """
    disallowed = disallowed_patch_fields(patch)
    if disallowed:
        raise DisallowedPatchFieldsError(disallowed)

    node_run = run_monitor.get_node_run(node_run_id)
    if node_run is None:
        raise NodeNotRunningError("not_found")
    if node_run["status"] != "running":
        raise NodeNotRunningError(node_run["status"])

    pid = node_run["pid"]
    if pid is None:
        raise NoLiveProcessError("no pid recorded for this node run")

    try:
        pgid = os.getpgid(pid)
        os.killpg(pgid, signal.SIGSTOP)
    except (ProcessLookupError, PermissionError) as exc:
        raise NoLiveProcessError(f"no live process for recorded pid {pid}") from exc

    run_id = node_run["run_id"]
    node_id = node_run["node_id"]
    # Everything between SIGSTOP (above) and SIGCONT (below) leaves the
    # target process frozen. None of these steps are the signal itself, so a
    # DB hiccup here (e.g. a lock timeout or disk-full sqlite3.OperationalError)
    # must not leave the process permanently stopped: best-effort SIGCONT it
    # back before propagating the original failure (bug-002).
    try:
        current_config = _resolve_live_node_config(run_monitor, db_path, node_run_id, node_id)
        outputs = {"output": node_run["output"], "output_detail": node_run["output_detail"]}
        run_state = {
            "status": "running",
            "start_timestamp": node_run["start_timestamp"],
            "pid": pid,
        }
        paused_at = utcnow()
        run_monitor.create_paused_node_record(
            node_run_id=node_run_id,
            run_id=run_id,
            node_id=node_id,
            pid=pid,
            inputs="{}",
            outputs=None if outputs["output"] is None else json.dumps(outputs),
            config=json.dumps(current_config),
            run_state=json.dumps(run_state),
            schema_version=_PAUSE_STATE_SCHEMA_VERSION,
            paused_at=paused_at,
        )
        run_monitor.move_node_run_status(node_run_id, "running", "paused")
        merged_config = {**current_config, **patch}
        # Before the process continues: a step that ends right away is recorded by the engine, and
        # that record must not be overwritten.
        run_monitor.move_node_run_status(node_run_id, "paused", "running")
    except Exception:
        try:
            os.killpg(pgid, signal.SIGCONT)
        except (ProcessLookupError, PermissionError):
            _logger.error(
                "pause_patch_resume_running_node: failed to persist paused "
                "state for node_run_id=%s (run_id=%s, pid=%s) and the "
                "best-effort SIGCONT recovery also failed -- the process is "
                "likely still stopped. Manual intervention required (e.g. "
                "`kill -CONT %s` or the debug.* WS handlers).",
                node_run_id,
                run_id,
                pid,
                pid,
            )
        else:
            _logger.error(
                "pause_patch_resume_running_node: failed to persist paused "
                "state for node_run_id=%s (run_id=%s, pid=%s) -- sent a "
                "best-effort SIGCONT to recover the process, but its "
                "node_run/paused_nodes state was left inconsistent.",
                node_run_id,
                run_id,
                pid,
            )
        raise

    try:
        os.killpg(pgid, signal.SIGCONT)
    except (ProcessLookupError, PermissionError) as exc:
        run_monitor.move_node_run_status(node_run_id, "running", "paused")
        # The process died while paused. Leave the paused record and
        # `paused` status untouched (mirrors api.py's own handling) so the
        # state is inspectable rather than silently lost.
        raise NoLiveProcessError(f"no live process for recorded pid {pid}") from exc

    run_monitor.update_paused_node_config(node_run_id, json.dumps(merged_config))
    run_monitor.delete_paused_node_record(node_run_id)

    return {
        "node_run_id": node_run_id,
        "run_id": run_id,
        "status": "running",
        "config": merged_config,
    }
