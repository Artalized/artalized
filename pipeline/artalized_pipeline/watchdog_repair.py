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

"""Typed inputs the Agent Watchdog passes to a bound repair pipeline (REQ-EXTENSION-084).

A ``watchdog:`` block may bind a pipeline instead of a skill. The engine starts
that pipeline as a nested run inside the recovery cycle and hands it the failed
node's evidence as pipeline inputs, so a repair pipeline never has to read the
engine's state to learn what failed or where its patch must go. ADR 0008 (pack
self-repair) describes the flow this serves.

This module owns three things and nothing else:

- the fixed set of input names a repair pipeline must declare
  (:data:`REPAIR_INPUT_NAMES`), which startup validation checks;
- the composition of those inputs from the failed node, including the installed
  files its ``script:`` or ``prompt_file:``, ``context.md`` and ``contract.json``
  resolve to and the helper scripts its script runs from the pack's scripts directory
  or its ``scripts/shared`` directory (REQ-PIPELINE-099, REQ-PIPELINE-100);
- the run-scoped evidence file holding the values a script input cannot carry,
  and a staged copy of each installed file, so a repair script never needs read
  access to a pack directory outside the workspace.

A script node's inputs reach it as environment variables only up to a fixed
ceiling (``runner._ENV_VAR_MAX_BYTES``); a larger value is left out of the
environment and reaches the script through ``$ARTALIZED_INPUT_FILE`` (REQ-BUG-032).
The failing node's resolved inputs, output and failure text can exceed it, so the
typed inputs carry a bounded copy of each long value and the evidence file
carries the whole of it.
"""

import json
import shutil
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from .binding import contract_file_path
from .contract import ContractValidationError, node_artifact
from .import_scan import ImportScan
from .models import PipelineConfig, PipelineNode
from .node_support import resolve_instruction_text
from .pack_resolution import resolve_pack_address, resolve_pack_revision
from .patched_assets import (
    installed_helper_files,
    installed_import_scan,
    installed_own_file,
    patched_copy_directory,
    repair_directory,
    repair_evidence_path,
    repair_finding_path,
)
from .prompt_regions import SOURCE_REFERENCE, PromptRegionError, ResolvedText

EVIDENCE_SCHEMA_VERSION = 1

# Well below the per-variable environment ceiling a script input is held to, so a
# bounded copy always fits beside the identifiers around it.
BOUNDED_INPUT_MAX_BYTES = 8_192

# REQ-PIPELINE-123: the one input the server supplies to a watchdog's integration pipeline.
INTEGRATION_FINDING_INPUT = "finding_path"

# REQ-PIPELINE-133: the optional top-level output of a repair pipeline that ends the recovery cycle,
# and the single value of it that does. Any other value, an empty value or an undeclared output
# keeps every attempt up to the watchdog's ``max_attempts``.
REPAIR_VERDICT_OUTPUT = "repair_verdict"
REPAIR_VERDICT_FINAL = "final"

# The optional top-level output of a repair pipeline that says, in one paragraph, why it published no
# patch (for example that the node is not repairable and why). The engine writes it into the
# incident's suggested fix; an undeclared or empty output adds nothing.
REPAIR_REASON_OUTPUT = "repair_reason"

REPAIR_INPUT_NAMES: tuple[str, ...] = (
    "pipeline_id",
    "node_id",
    "node_type",
    "run_id",
    "failed_node_run_id",
    "failure_reason",
    "failure_evidence",
    "node_inputs",
    "node_output",
    "output_detail",
    "source_paths",
    "patched_copy_dir",
    "repair_dir",
    "finding_path",
    "evidence_file",
    "pack_revision",
    "node_pack",
    "attempt_number",
    "max_attempts",
    "previous_attempt_note",
    "node_reference",
    "exit_code",
)


@dataclass(frozen=True)
class FailedNodeEvidence:
    """What the engine knows about one terminally failed node at recovery time."""

    pipeline_id: str
    node: PipelineNode
    run_id: str
    run_key: str
    variable_scope: str | None
    failed_node_run_id: str | None
    failure_reason: str
    failure_evidence: str
    resolved_inputs: Mapping[str, str]
    stdin: str | None
    output: str | None
    output_detail: str | None
    node_pack: str | None
    # REQ-PIPELINE-125: the text of the failed script node's ``reference`` document, if any.
    reference_text: str | None = None
    # REQ-PIPELINE-133: the process exit code of a script node that exited non-zero; ``None``
    # for every failure with no process exit code (a timeout, an agent node, an agent_router node).
    exit_code: int | None = None


def bounded_text(value: str | None, *, evidence_file_hint: str) -> str:
    """Return *value* cut to :data:`BOUNDED_INPUT_MAX_BYTES`, marking any cut.

    The cut never splits a UTF-8 sequence, and the marker names the evidence file
    that holds the whole value.
    """
    text = value or ""
    encoded = text.encode("utf-8")
    if len(encoded) <= BOUNDED_INPUT_MAX_BYTES:
        return text
    marker = f"\n...[truncated {len(encoded) - BOUNDED_INPUT_MAX_BYTES} bytes; full value in {evidence_file_hint}]"
    budget = BOUNDED_INPUT_MAX_BYTES - len(marker.encode("utf-8"))
    head = encoded[: max(budget, 0)].decode("utf-8", errors="ignore")
    return f"{head}{marker}"


def read_node_reference_markup(workspace_root: Path, node: PipelineNode) -> tuple[Path | None, str]:
    """Return the file a script node's ``reference:`` names and its text as written (REQ-PIPELINE-125).

    ``(None, "")`` when the node declares none, or when the file cannot be read now: the
    repair then runs without it rather than failing on a document that only explains the step.
    The text still carries its config regions and ``${...}`` sites; every consumer reads it
    through :func:`read_node_reference`, which resolves them.
    """
    if node.reference is None:
        return None, ""
    try:
        path = resolve_pack_address(workspace_root, node.reference)
        text = path.read_text(encoding="utf-8") if path is not None and path.is_file() else ""
    except (OSError, UnicodeDecodeError):
        return None, ""
    return path, text


def read_node_reference(
    workspace_root: Path, node: PipelineNode, pipeline_config: PipelineConfig
) -> tuple[Path | None, ResolvedText]:
    """Return a script node's reference file and its text resolved for this run (REQ-PIPELINE-143).

    The reference is instruction text like a prompt: its config regions and ``${config.<id>}``
    sites resolve from the run's resolved settings by the same procedure
    (:func:`resolve_instruction_text`), so a consumer receives the one arm that applies and no
    markers. The returned :class:`ResolvedText` carries the decisions for the node run's record;
    a text with no markup comes back unchanged. A reference whose markup became malformed after
    startup validated it resolves to an empty text, like one that cannot be read, rather than
    handing a repair agent every arm.
    """
    path, markup = read_node_reference_markup(workspace_root, node)
    try:
        resolved = resolve_instruction_text(markup, pipeline_config, SOURCE_REFERENCE)
    except PromptRegionError:
        return path, ResolvedText("")
    return path, resolved if resolved is not None else ResolvedText("")


def installed_source_paths(
    workspace_root: Path, node: PipelineNode, own_pack: str | None
) -> dict[str, str | None]:
    """Return the installed files a node's script, brief and contract resolve to.

    A key is ``None`` when the node has no such file: an inline ``script:`` body or
    a ``command:`` node has no script file, a node with no bundle has no brief and a
    node bound to no contract has no contract file. An agent node's ``prompt_file:``
    is reported under ``script``, the key of the one file a node names itself
    (:func:`installed_own_file`).
    Only files that exist are named.
    """
    context: Path | None = None
    contract: Path | None = None
    if node.skill:
        try:
            context = node_artifact(workspace_root, node.skill, "context.md")
            contract = node_artifact(workspace_root, node.skill, "contract.json")
        except ContractValidationError:
            context = None
            contract = None
    if contract is None and node.contract:
        candidate = contract_file_path(workspace_root, node.contract, own_pack)
        contract = candidate if candidate.is_file() else None

    def named(path: Path | None) -> str | None:
        return str(path.resolve()) if path is not None and path.is_file() else None

    return {
        "script": named(installed_own_file(workspace_root, node)),
        "context": named(context),
        "contract": named(contract),
    }


def installed_helper_paths(
    workspace_root: Path, node: PipelineNode, scan: ImportScan | None = None
) -> dict[str, str]:
    """Return the helper scripts the node's script runs, by pack-relative path to installed path.

    The key is ``scripts/<file>`` or ``scripts/shared/<file>`` (REQ-PIPELINE-100).

    Kept apart from :func:`installed_source_paths` on purpose: a reader that
    predates helpers raises on a key it does not know in ``source_paths`` and
    ``staged_paths``, so helpers travel under their own evidence key. A caller that already
    holds the node's :func:`installed_import_scan` passes it so the module graph is parsed once.
    """
    return {
        pack_path: str(path.resolve())
        for pack_path, path in installed_helper_files(workspace_root, node, scan).items()
    }


def installed_unfollowed_imports(
    workspace_root: Path, node: PipelineNode, scan: ImportScan | None = None
) -> list[dict[str, object]]:
    """Return the dynamic imports the helper scan did not follow (REQ-PIPELINE-148).

    Each row is ``{"pack_path": <file>, "line": <number>}``: a call of ``importlib`` or
    ``__import__`` with a computed module name, whose target is unknown statically and
    so stays unpatchable.
    """
    import_scan = scan if scan is not None else installed_import_scan(workspace_root, node)
    return [dict(row) for row in import_scan.not_followed]


def _declared_output_keys(node: PipelineNode) -> list[str]:
    return sorted({*node.output_schema.keys(), *node.stdout_output_keys})


def _required_output_keys(node: PipelineNode) -> list[str]:
    """The declared outputs a replay must see the script produce.

    A key sourced from stdout (``output: stdout``) is left out. The engine fills it from the last
    non-empty stdout line and accepts an empty value, so a node that reports through
    ``$ARTALIZED_OUTPUT_FILE`` and prints nothing, such as every generated wrapper, runs cleanly with
    that key empty. Listing it would make a regression test demand output the engine never requires,
    and withhold the repair of a healthy-after-repair node.
    """
    return sorted(
        key
        for key, spec in node.output_schema.items()
        if spec.required and key not in node.stdout_output_keys
    )


STAGED_DIRECTORY_NAME = "installed"
STAGED_HELPER_DIRECTORY_NAME = "helper"


def stage_installed_sources(
    evidence_path: Path, source_paths: Mapping[str, str | None]
) -> dict[str, str | None]:
    """Copy each installed file next to the evidence file and return the copies' paths.

    The copies sit under ``<evidence name>/installed/``, inside the run directory,
    which the sandbox lets a script read. They keep each file's own name and mode,
    so a regression test run against a staged copy sees what the installed file
    would do.
    """
    staged_directory = evidence_path.parent / evidence_path.stem / STAGED_DIRECTORY_NAME
    staged: dict[str, str | None] = {}
    for kind, source in source_paths.items():
        if source is None:
            staged[kind] = None
            continue
        destination = staged_directory / kind / Path(source).name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        staged[kind] = str(destination)
    return staged


def stage_helper_files(
    evidence_path: Path, helper_paths: Mapping[str, str]
) -> list[dict[str, str]]:
    """Copy each helper script next to the evidence file; return the ``helper_files`` rows.

    *helper_paths* maps a helper's pack-relative path (``scripts/<file>`` or
    ``scripts/shared/<file>``) to its installed path. A helper keeps its own file
    name under ``<evidence name>/installed/helper/``, so the repair worktree can
    hold it beside the script, brief and contract; its row names that file name
    and the ``pack_path`` it is found at. Two helpers sharing a file name get two
    rows and one staged file, which node-repair reports as not repairable by a
    flat copy.
    """
    staged_directory = (
        evidence_path.parent
        / evidence_path.stem
        / STAGED_DIRECTORY_NAME
        / STAGED_HELPER_DIRECTORY_NAME
    )
    rows: list[dict[str, str]] = []
    for pack_path, installed in sorted(helper_paths.items()):
        name = pack_path.rsplit("/", 1)[-1]
        destination = staged_directory / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(installed, destination)
        rows.append(
            {
                "name": name,
                "pack_path": pack_path,
                "installed_path": installed,
                "staged_path": str(destination),
            }
        )
    return rows


def write_failure_evidence(
    workspace_root: Path,
    evidence: FailedNodeEvidence,
    source_paths: Mapping[str, str | None],
    helper_paths: Mapping[str, str] | None = None,
    imports_not_followed: Sequence[Mapping[str, object]] = (),
) -> Path:
    """Write the full failure evidence to its run-scoped file and return the path."""
    path = repair_evidence_path(
        workspace_root, evidence.run_key, evidence.node.id, evidence.variable_scope
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    staged_paths = stage_installed_sources(path, source_paths)
    helper_files = stage_helper_files(path, helper_paths or {})
    document = {
        "version": EVIDENCE_SCHEMA_VERSION,
        "pipeline_id": evidence.pipeline_id,
        "node_id": evidence.node.id,
        "node_type": evidence.node.type.value,
        "run_id": evidence.run_key,
        "failed_node_run_id": evidence.failed_node_run_id,
        "failure_reason": evidence.failure_reason,
        "failure_evidence": evidence.failure_evidence,
        "resolved_inputs": dict(evidence.resolved_inputs),
        "stdin": evidence.stdin,
        "output": evidence.output,
        "output_detail": evidence.output_detail,
        "declared_output_keys": _declared_output_keys(evidence.node),
        "required_output_keys": _required_output_keys(evidence.node),
        "stdout_output_keys": sorted(evidence.node.stdout_output_keys),
        "routing_script": evidence.node.outputs_config is not None,
        "reference_text": evidence.reference_text or "",
        "exit_code": evidence.exit_code,
        "source_paths": dict(source_paths),
        "staged_paths": staged_paths,
        "helper_files": helper_files,
        "helper_imports_not_followed": [dict(row) for row in imports_not_followed],
    }
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    return path


def build_repair_inputs(
    workspace_root: Path,
    exec_root: Path | None,
    evidence: FailedNodeEvidence,
    *,
    attempt_number: int,
    max_attempts: int,
    previous_attempt_note: str | None,
) -> dict[str, str]:
    """Compose the typed inputs for one repair-pipeline invocation.

    Writes the evidence file as a side effect and names it in ``evidence_file``.
    Every value is a string, as every pipeline input is.
    """
    node = evidence.node
    scope = evidence.variable_scope
    source_paths = installed_source_paths(workspace_root, node, evidence.node_pack)
    import_scan = installed_import_scan(workspace_root, node)
    helper_paths = installed_helper_paths(workspace_root, node, import_scan)
    evidence_file = write_failure_evidence(
        workspace_root,
        evidence,
        source_paths,
        helper_paths,
        installed_unfollowed_imports(workspace_root, node, import_scan),
    )
    hint = str(evidence_file)
    pack_revision = (
        resolve_pack_revision(workspace_root, evidence.node_pack) if evidence.node_pack else None
    )
    return {
        "pipeline_id": evidence.pipeline_id,
        "node_id": node.id,
        "node_type": node.type.value,
        "run_id": evidence.run_key,
        "failed_node_run_id": evidence.failed_node_run_id or "",
        "failure_reason": bounded_text(evidence.failure_reason, evidence_file_hint=hint),
        "failure_evidence": bounded_text(evidence.failure_evidence, evidence_file_hint=hint),
        "node_inputs": bounded_text(
            json.dumps(dict(evidence.resolved_inputs)), evidence_file_hint=hint
        ),
        "node_output": bounded_text(evidence.output, evidence_file_hint=hint),
        "output_detail": bounded_text(evidence.output_detail, evidence_file_hint=hint),
        "source_paths": json.dumps(source_paths),
        "patched_copy_dir": str(
            patched_copy_directory(workspace_root, evidence.run_key, node.id, scope)
        ),
        "repair_dir": str(repair_directory(workspace_root, evidence.run_key, node.id, scope)),
        "finding_path": str(repair_finding_path(workspace_root, evidence.run_key, node.id, scope)),
        "evidence_file": hint,
        "pack_revision": pack_revision or "",
        "node_pack": evidence.node_pack or "",
        "attempt_number": str(attempt_number),
        "max_attempts": str(max_attempts),
        "previous_attempt_note": previous_attempt_note or "",
        "node_reference": bounded_text(evidence.reference_text, evidence_file_hint=hint),
        "exit_code": "" if evidence.exit_code is None else str(evidence.exit_code),
    }
