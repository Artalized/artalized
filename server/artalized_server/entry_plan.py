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

"""The one server helper that runs the state probe and derives an entry plan (REQ-PIPELINE-136).

Every verb that starts from an entry plan (`runs.continue`, `runs.enter`, a trigger) calls
this module, so the probe is consulted one way and never invokes an agent. The work is
blocking, so a handler calls it through `asyncio.to_thread`.
"""

from functools import lru_cache
from pathlib import Path
from typing import Any

from artalized_pipeline.engine import (
    PipelineStartupError,
    _load_invocation_context,
    _load_trigger_inputs,
    load_pipeline_config,
)
from artalized_pipeline.entry_plan import (
    PIPELINE_PROBE_SCOPE,
    STATE_PROBE_TIMEOUT_SECONDS,
    EntryPlan,
    EntryPlanRefusal,
)
from artalized_pipeline.entry_plan_adapter import (
    PROBE_ALWAYS,
    PROBE_WHEN_NEEDED,
    BuiltEntryPlan,
    build_entry_plan,
)
from artalized_pipeline.generated_packs import GenerationError
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.invocation_context import InvocationContext
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_pipeline.state_probe import StateProbeError

from .pack_key_scope import run_start_resolution_scope
from .pack_resolution import pipeline_yaml_path

__all__ = [
    "STATE_PROBE_TIMEOUT_SECONDS",
    "declares_state_probe",
    "PROBE_ALWAYS",
    "PROBE_WHEN_NEEDED",
    "derive_for_continue",
    "derive_for_start",
    "parse_entry_plan",
    "refusal_frame",
    "entry_plan_answer_fields",
]


class EntryPlanDerivationFailure(Exception):
    """The derivation could not finish: a probe refusal or a pipeline that does not start."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.details = details or {}


def parse_entry_plan(raw: object) -> EntryPlan:
    """Parse a request's `entry_plan` object.

    Raises:
        ValueError: the object is not a valid plan document.
    """
    if not isinstance(raw, dict):
        raise ValueError("entry_plan must be an object")
    return EntryPlan.from_dict(raw)


def _execution_root(workspace_path: str, context: InvocationContext | None) -> Path:
    if context is not None and context.exec_cwd:
        return Path(context.exec_cwd)
    return Path(workspace_path)


def _derive(
    *,
    workspace_path: str,
    pipeline_config: str,
    inputs: dict[str, str],
    context: InvocationContext | None,
    binding_profile: str | None,
    **options: Any,
) -> BuiltEntryPlan:
    try:
        # The plan predicts a run, so the generated pack's key is resolved from file contents,
        # once for the whole derivation: startup validation resolves every script node's file.
        with run_start_resolution_scope():
            return build_entry_plan(
                workspace_root=Path(workspace_path),
                pipeline_path=pipeline_yaml_path(workspace_path, pipeline_config),
                exec_root=_execution_root(workspace_path, context),
                inputs=inputs,
                invocation_context=context,
                binding_profile=binding_profile,
                **options,
            )
    except StateProbeError as error:
        raise EntryPlanDerivationFailure(error.code.value, str(error), error.details) from error
    except (PipelineStartupError, GenerationError) as error:
        # A generator that refuses is a pipeline that does not start: the client gets the
        # generator's own reason, the way a run refused at startup carries it.
        raise EntryPlanDerivationFailure("configuration_error", str(error)) from error


def derive_for_continue(
    db_path: Path,
    workspace_path: str,
    pipeline_config: str,
    source_run: dict,
    rerun: list[str],
    *,
    caller_plan: EntryPlan | None,
    from_state: bool,
    use_recorded: bool,
) -> BuiltEntryPlan:
    """Derive the entry plan of a continuation of *source_run*.

    The recorded results come first and the probe is consulted for the nodes they cannot
    decide (every node with *from_state*); the caller's plan wins for the nodes it names.

    Raises:
        EntryPlanDerivationFailure: the probe was refused or the pipeline does not start.
    """
    identity_store = IdentityStore(db_path)
    return _derive(
        workspace_path=workspace_path,
        pipeline_config=pipeline_config,
        inputs=_load_trigger_inputs(identity_store, source_run["id"]),
        context=_load_invocation_context(identity_store, source_run["id"]),
        binding_profile=source_run.get("binding_profile"),
        state=EngineStateStore(db_path),
        db_path=db_path,
        identity_store=identity_store,
        source_run_id=source_run["id"],
        use_recorded=use_recorded,
        rerun=rerun,
        caller_plan=caller_plan,
        from_state=from_state,
        probe_mode=PROBE_WHEN_NEEDED,
    )


def derive_for_start(
    workspace_path: str,
    pipeline_config: str,
    *,
    inputs: dict[str, str],
    context: InvocationContext | None,
    caller_plan: EntryPlan | None,
    from_state: bool,
    binding_profile: str | None = None,
    db_path: Path | None = None,
) -> BuiltEntryPlan:
    """Derive the entry plan of work that has no run record: the probe is always consulted.

    Raises:
        EntryPlanDerivationFailure: the probe was refused or the pipeline does not start.
    """
    return _derive(
        workspace_path=workspace_path,
        pipeline_config=pipeline_config,
        inputs=inputs,
        context=context,
        binding_profile=binding_profile,
        caller_plan=caller_plan,
        from_state=from_state,
        db_path=db_path,
        probe_mode=PROBE_ALWAYS,
    )


def refusal_frame(built: BuiltEntryPlan | EntryPlanDerivationFailure) -> dict[str, Any]:
    """Return the error frame for a refused derivation; nothing was created."""
    frame: dict[str, Any]
    if isinstance(built, EntryPlanDerivationFailure):
        frame = {"type": "error", "code": built.code, "message": str(built), **built.details}
    else:
        code = built.refusal_code or EntryPlanRefusal.ENTRY_UNDECIDED
        frame = {
            "type": "error",
            "code": code.value,
            "message": built.refusal_message,
            "nodes": built.refusal_nodes,
            "contradictions": built.contradictions,
            "undecided": built.undecided,
            "errors": [error.to_dict() for error in built.errors],
        }
    return frame


@lru_cache(maxsize=1024)
def _declares_state_probe_of(
    yaml_path: Path, workspace_root: Path | None, modified_ns: int, size: int
) -> bool:
    """Parse the file once per version of it; *modified_ns* and *size* key the cache."""
    declared = False
    try:
        declared = (
            load_pipeline_config(yaml_path, workspace_root, defer_overlay=True).state_probe
            is not None
        )
    except Exception:  # noqa: BLE001 -- a listing accessor must never fail the listing
        declared = False
    return declared


def declares_state_probe(yaml_path: Path, workspace_root: Path | None = None) -> bool:
    """Return whether the pipeline declares a `state_probe:` block the engine accepts.

    The engine's own parse is the single source: a block it would refuse at startup is
    not reported as declared, and a missing, unreadable or malformed file declares none.
    The pack's own declaration is read (no project overlay), and the answer is kept per
    version of the file so a listing does not parse every pipeline again.
    """
    declared = False
    try:
        stat = yaml_path.stat()
    except OSError:
        return declared
    return _declares_state_probe_of(yaml_path, workspace_root, stat.st_mtime_ns, stat.st_size)


def entry_plan_answer_fields(built: BuiltEntryPlan | None) -> dict[str, Any]:
    """Return the fields an answer adds when the probe was consulted or the plan assumes nodes."""
    fields: dict[str, Any] = {"state_probe_timeout_seconds": STATE_PROBE_TIMEOUT_SECONDS}
    if built is not None and (built.consulted_probe or built.has_assumed_nodes):
        fields.update(
            {
                "entry_plan": built.plan.to_dict(),
                "probe_result": built.probe_results.get(PIPELINE_PROBE_SCOPE),
                "plan_decisions": built.decisions,
                "entry_plan_differences": built.differences,
            }
        )
    return fields
