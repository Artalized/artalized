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

"""Run a pipeline's state probe through the script execution path (REQ-PIPELINE-136 AC-005).

A probe is a pack script, never an agent. It runs in the extension sandbox,
confined to the workspace, under the grants of its pack and within a time limit,
and it writes no identity row and no usage row. The engine compares the workspace
record before and after: a probe never writes. Every refusal leaves nothing
started and names its cause; a probe that failed is never read as nothing being done.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from artalized_pipeline.entry_plan import STATE_PROBE_TIMEOUT_SECONDS, EntryPlanRefusal
from artalized_pipeline.models import NodeType, PipelineNode, StateProbeConfig
from artalized_pipeline.output_schema import OutputField, OutputValidationError, validate_outputs
from artalized_pipeline.replay_snapshot import git_output
from artalized_pipeline.run_continuation import (
    DIFFERENCE_MISSING_DIRECTORY,
    capture_workspace_state,
    compare_workspace_state,
)
from artalized_pipeline.runner import NodeExecutionError, execute_script_node
from artalized_pipeline.sandbox import SandboxLimitExceeded
from artalized_pipeline.state_probe_result import (
    NODE_DONE,
    ProbeEvidence,
    ProbeNodeState,
    StateProbeResult,
    StateProbeResultError,
    parse_state_probe_result,
)

PROBE_NODE_ID = "state_probe"
PROBE_CONTEXT_ENV_VAR = "ARTALIZED_STATE_PROBE_CONTEXT"

EVIDENCE_FILE = "file"
EVIDENCE_GIT_REF = "git_ref"
EVIDENCE_COMMIT = "commit"


class StateProbeError(Exception):
    """A state probe was refused; `code` is the documented refusal and nothing has started."""

    def __init__(
        self, code: EntryPlanRefusal, message: str, details: Mapping[str, Any] | None = None
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = dict(details or {})


def _probe_node(config: StateProbeConfig) -> PipelineNode:
    """Build the synthetic script node the block describes; it resolves as a `script` node does."""
    return PipelineNode(
        id=PROBE_NODE_ID,
        type=NodeType.SCRIPT,
        script=config.script,
        command=config.command,
        capabilities=config.capabilities,
    )


def _context_document(
    exec_root: Path,
    invocation_context: Mapping[str, Any] | str | None,
    scope_node_ids: Sequence[str],
) -> str:
    context = (
        json.loads(invocation_context)
        if isinstance(invocation_context, str)
        else invocation_context
    )
    return json.dumps(
        {
            "invocation_context": context,
            "exec_dir": str(exec_root),
            "node_ids": list(scope_node_ids),
        },
        sort_keys=True,
    )


def _workspace_directories(workspace_root: Path, exec_root: Path) -> list[Path]:
    return sorted({workspace_root.resolve(), exec_root.resolve()})


def _differences_since(
    before: Mapping[str, Any], directories: Sequence[Path]
) -> list[dict[str, Any]]:
    """Return what differs from the record *before*, taken just before the probe ran.

    A directory that held no commit before the probe has no record to compare; when it
    still holds none afterwards nothing differs, so it is not reported as changed.
    """
    unrecorded = {
        directory for directory, state in before["directories"].items() if state.get("missing")
    }
    return [
        difference
        for difference in compare_workspace_state(before, directories)
        if not (
            difference["difference"] == DIFFERENCE_MISSING_DIRECTORY
            and difference["directory"] in unrecorded
        )
    ]


def _run_probe_script(
    config: StateProbeConfig,
    *,
    workspace_root: Path,
    exec_root: Path,
    inputs: Mapping[str, str],
    context: str,
    pipeline_pack: str | None,
    db_path: Path | None,
    timeout_seconds: float,
) -> str:
    """Run the probe and return its stdout; a non-zero exit or an exceeded limit is `probe_failed`."""
    captured: dict[str, str] = {}
    try:
        execute_script_node(
            _probe_node(config),
            workspace_root,
            exec_root=exec_root,
            pipeline_pack=pipeline_pack,
            db_path=db_path,
            resolved_inputs=dict(inputs),
            wall_clock_seconds=timeout_seconds,
            stream_capture=captured,
            extra_environment={PROBE_CONTEXT_ENV_VAR: context},
        )
    except SandboxLimitExceeded as exc:
        if exc.limit != "wall_clock":
            raise StateProbeError(
                EntryPlanRefusal.PROBE_FAILED,
                f"state probe {exc.ending}: {exc}",
                {"cause": exc.limit},
            ) from exc
        raise StateProbeError(
            EntryPlanRefusal.PROBE_FAILED,
            f"state probe stopped at its time limit of {timeout_seconds:g}s: {exc}",
            {"cause": "timeout", "timeout_seconds": timeout_seconds},
        ) from exc
    except NodeExecutionError as exc:
        raise StateProbeError(
            EntryPlanRefusal.PROBE_FAILED,
            f"state probe failed: {exc}",
            {
                "cause": "exit",
                "returncode": captured.get("returncode"),
                "stderr": captured.get("stderr"),
            },
        ) from exc
    return captured.get("stdout", "")


def _verify_evidence(
    evidence: ProbeEvidence, workspace_root: Path, exec_root: Path, node_id: str
) -> ProbeEvidence:
    """Verify a file, git ref or commit item; any other kind is recorded unverified (D-10)."""
    verified: bool | None
    if evidence.kind == EVIDENCE_FILE:
        candidate = Path(evidence.locator)
        resolved = (candidate if candidate.is_absolute() else exec_root / candidate).resolve()
        inside = any(
            resolved == root or root in resolved.parents
            for root in _workspace_directories(workspace_root, exec_root)
        )
        verified = inside and resolved.exists()
    elif evidence.kind in (EVIDENCE_GIT_REF, EVIDENCE_COMMIT):
        verified = (
            git_output(
                exec_root, "rev-parse", "--verify", "--quiet", f"{evidence.locator}^{{commit}}"
            )
            is not None
        )
    else:
        return replace(evidence, verified=False)
    if not verified:
        raise StateProbeError(
            EntryPlanRefusal.PROBE_INVALID,
            f"state probe evidence for node '{node_id}' does not hold: {evidence.kind} "
            f"'{evidence.locator}'",
            {"node": node_id, "evidence": evidence.to_dict()},
        )
    return replace(evidence, verified=True)


def _check_result(
    result: StateProbeResult,
    scope_node_ids: Sequence[str],
    output_schemas: Mapping[str, Mapping[str, OutputField]],
    workspace_root: Path,
    exec_root: Path,
) -> StateProbeResult:
    scope = set(scope_node_ids)
    unknown = sorted(
        {node for node in result.nodes if node not in scope}
        | {node for item in result.contradictions for node in item.nodes if node not in scope}
    )
    if unknown:
        raise StateProbeError(
            EntryPlanRefusal.PROBE_INVALID,
            f"state probe names nodes the pipeline's scope does not contain: {unknown}",
            {"unknown_nodes": unknown},
        )
    checked: dict[str, ProbeNodeState] = {}
    for node_id, state in result.nodes.items():
        if state.state != NODE_DONE:
            checked[node_id] = state
            continue
        schema = dict(output_schemas.get(node_id) or {})
        try:
            if schema:
                validate_outputs(schema, dict(state.outputs), node_id)
        except OutputValidationError as exc:
            raise StateProbeError(
                EntryPlanRefusal.PROBE_INVALID,
                f"state probe reports node '{node_id}' done with outputs that do not satisfy its "
                f"declared outputs: {exc}",
                {"node": node_id},
            ) from exc
        evidence = tuple(
            _verify_evidence(item, workspace_root, exec_root, node_id) for item in state.evidence
        )
        checked[node_id] = replace(state, evidence=evidence)
    return replace(result, nodes=checked)


def run_state_probe(
    config: StateProbeConfig,
    *,
    workspace_root: Path,
    exec_root: Path,
    inputs: Mapping[str, str],
    invocation_context: Mapping[str, Any] | str | None,
    scope_node_ids: Sequence[str],
    output_schemas: Mapping[str, Mapping[str, OutputField]] | None = None,
    pipeline_pack: str | None = None,
    db_path: Path | None = None,
    timeout_seconds: float = STATE_PROBE_TIMEOUT_SECONDS,
) -> StateProbeResult:
    """Run the probe and return its verified result.

    The probe receives the run's *inputs* the way a script node receives its
    inputs, and its invocation context, execution directory and the ids of
    *scope_node_ids* in the JSON document named by `ARTALIZED_STATE_PROBE_CONTEXT`.
    *output_schemas* maps a node id to its declared outputs, which a `done` node's
    outputs must satisfy. *db_path* is the state database holding the pack
    capability grants; without it a probe that needs one is refused.

    Raises:
        StateProbeError: `probe_failed` (non-zero exit or exceeded limit),
            `probe_changed_workspace` (the workspace record differs after the run) or
            `probe_invalid` (the result does not satisfy the schema, names a node
            outside the scope, has `done` outputs the node does not declare, or carries
            evidence that does not hold).
    """
    directories = _workspace_directories(workspace_root, exec_root)
    before = capture_workspace_state(directories)
    failure: StateProbeError | None = None
    stdout = ""
    try:
        stdout = _run_probe_script(
            config,
            workspace_root=workspace_root,
            exec_root=exec_root,
            inputs=inputs,
            context=_context_document(exec_root, invocation_context, scope_node_ids),
            pipeline_pack=pipeline_pack,
            db_path=db_path,
            timeout_seconds=timeout_seconds,
        )
    except StateProbeError as exc:
        failure = exc
    differences = _differences_since(before, directories)
    if differences:
        raise StateProbeError(
            EntryPlanRefusal.PROBE_CHANGED_WORKSPACE,
            "state probe changed the workspace; a probe never writes",
            {"differences": differences},
        )
    if failure is not None:
        raise failure
    try:
        parsed = parse_state_probe_result(stdout)
    except StateProbeResultError as exc:
        raise StateProbeError(EntryPlanRefusal.PROBE_INVALID, str(exc)) from exc
    return _check_result(parsed, scope_node_ids, output_schemas or {}, workspace_root, exec_root)
