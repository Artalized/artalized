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

"""Reuse plan, workspace and settings comparisons behind `runs.continue` (REQ-PIPELINE-134, REQ-PIPELINE-155).

All are computed from the rows the source run recorded and the present
workspace, in the server process, without running a node. The plan is the
decision the engine takes when it enters each scope, so the answer and the run
cannot disagree.
"""

import logging
from pathlib import Path

from artalized_pipeline.engine import PipelineStartupError, startup_error_cause
from artalized_pipeline.generated_packs import GenerationError
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation import compare_workspace_state
from artalized_pipeline.run_continuation_plan import (
    build_continuation_plan,
    continuation_setting_differences,
)
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore

from .invocation_context import InvocationContext
from .pack_key_scope import run_start_resolution_scope
from .pack_resolution import pipeline_yaml_path
from .runner import _sanitize_failure_message

logger = logging.getLogger(__name__)


def compute_reuse_plan(
    db_path: Path,
    workspace_path: str,
    pipeline_config: str,
    source_run: dict,
    rerun: list[str],
) -> tuple[list[dict], str | None]:
    """Return the reuse plan of a continuation of *source_run* and why it is unavailable, if so.

    The plan is empty, with the startup-validation message as the reason, when the
    pipeline no longer passes startup validation: the continuation would end
    `failed` with `configuration_error` and run no node.
    """
    plan: list[dict] = []
    unavailable: str | None = None
    # Planning predicts a run, so it resolves the generated pack's key from file contents,
    # once for the whole computation: startup validation resolves every script node's file.
    try:
        with run_start_resolution_scope():
            plan = build_continuation_plan(
                workspace_root=Path(workspace_path),
                pipeline_path=pipeline_yaml_path(workspace_path, pipeline_config),
                state=EngineStateStore(db_path),
                identity_store=IdentityStore(db_path),
                source_run_id=source_run["id"],
                rerun=rerun,
                binding_profile=source_run.get("binding_profile"),
            )
    except (PipelineStartupError, GenerationError) as error:
        unavailable = str(error)
    return plan, unavailable


def _not_compared_reason(error: Exception) -> str:
    """The cause in *error* on one line, fit to show a client.

    The engine words its errors for a refused start, but the continuation does start. The text
    can embed what a pack's command printed, so it is redacted and capped like a failure reason.
    """
    text = " ".join(startup_error_cause(error).split()) or type(error).__name__
    return _sanitize_failure_message(text)


def compare_settings(
    db_path: Path, workspace_path: str, pipeline_config: str, source_run: dict
) -> tuple[list[dict], str | None]:
    """Return the settings a continuation of *source_run* carries that differ from the current ones.

    The second value is the reason, on one line, when they could not be compared; there
    are no differences then, because a partial list would read as a complete one.
    """
    differences: list[dict] = []
    not_compared: str | None = None
    try:
        with run_start_resolution_scope():
            differences = continuation_setting_differences(
                workspace_root=Path(workspace_path),
                pipeline_path=pipeline_yaml_path(workspace_path, pipeline_config),
                identity_store=IdentityStore(db_path),
                source_run_id=source_run["id"],
                binding_profile=source_run.get("binding_profile"),
                db_path=db_path,
            )
    # The comparison only informs and the continuation uses the recorded values, so no
    # failure in it, of whatever type, may stop the request.
    except Exception as error:
        logger.warning("settings of run %s could not be compared", source_run["id"], exc_info=True)
        not_compared = _not_compared_reason(error)
    return differences, not_compared


def workspace_differences(record: dict | None, source_run: dict, workspace_path: str) -> list[dict]:
    """Compare the workspace *record* of the source run with the present state.

    Without a record the directory named is the source run's execution
    directory, else its workspace.
    """
    expected = [workspace_path]
    context = InvocationContext.from_json(source_run.get("invocation_context"))
    if context is not None and context.exec_cwd:
        expected = [context.exec_cwd]
    return compare_workspace_state(record, expected)


def describe_differences(differences: list[dict]) -> str:
    """Render *differences* for the `workspace_changed` message, one clause per directory."""
    clauses = [
        f"{difference['directory']}: {difference['difference']}" for difference in differences
    ]
    return "workspace changed since the run ended (" + "; ".join(clauses) + ")"
