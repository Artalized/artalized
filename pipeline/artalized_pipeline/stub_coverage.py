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

"""Deterministic coverage-artifact generator with reconcile (REQ-PIPELINE-071).

Derives a `<pipeline>.stub-coverage.json` file from a pipeline alone -- no
pipeline execution -- by calling straight into `stub_paths.py`'s pure
enumeration/simulation. This is a Python script, not an agent or workflow,
per the spec's own "Determinism Over Inference" rationale: every branch
point in the shipped corpus declares its selecting value literally (a
`map:` entry, an agent_router branch key), so there is nothing to infer.

**JSON, not YAML** -- deliberately, even though YAML would read more
naturally beside a `.yaml` pipeline. `deploy.py`'s pack deployment (and every
other pipeline-discovery glob in this codebase, e.g. `list_pack_pipeline_
configs`) treats every `*.yaml`/`*.yml` file under a pack's `pipelines/`
directory as a standalone pipeline definition to install and validate --
exactly the collision `example-config.yaml`'s own sibling settings file
(`example-config.config.json`) already avoids by using `.json` for the same
reason (see that pipeline's comments). A `.stub-coverage.yaml` sidecar would
be silently deployed and registered as if it were its own broken pipeline.
Confirmed empirically while wiring Task 10: `deploy_pack_from_source` copies
any file whose suffix is `.yaml`/`.yml` under `pipelines/`, no exceptions.

The artifact is written beside the pipeline it covers, is plain diffable
JSON, and is always regenerated from the CURRENT pipeline on every
`generate`/`reconcile` call -- AC-008 requires the path set never be read
back from the artifact, so this module never does; the artifact is a
committed, reviewable RECORD of what the generator most recently derived,
not an input to any decision this module or the stub-run driver makes.

"Reconcile" is diff-and-report, not merge: the file content this module
writes is always exactly the freshly-derived set (which is the one
authoritative source of truth per AC-008). What reconcile adds on top of a
bare overwrite is the REPORT -- which paths were added, which were removed,
and which of the removed ones named a node or branch value that no longer
exists at all (a "stale override", worth a distinct call-out from "simply no
longer reachable") -- so a reviewer sees the diff's story, not just the diff.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path

from .engine import validate_pipeline_startup
from .stub_paths import decision_values, enumerate_paths


@dataclass(frozen=True)
class CoveragePath:
    forced_node: str
    forced_value: str
    expected_terminals: tuple[str, ...]

    def to_dict(self) -> dict:
        return {
            "forced_node": self.forced_node,
            "forced_value": self.forced_value,
            "expected_terminals": list(self.expected_terminals),
        }


@dataclass(frozen=True)
class CoverageArtifact:
    """The full derived content of one pipeline's coverage artifact."""

    pipeline_id: str
    paths: dict[str, CoveragePath] = field(default_factory=dict)
    fanout_overrides: dict[str, str] = field(default_factory=dict)
    non_derivable_fanouts: tuple[str, ...] = field(default_factory=tuple)

    def to_json_dict(self) -> dict:
        return {
            "pipeline": self.pipeline_id,
            "paths": {path_id: self.paths[path_id].to_dict() for path_id in sorted(self.paths)},
            "fanout_overrides": dict(sorted(self.fanout_overrides.items())),
            "non_derivable_fanouts": sorted(self.non_derivable_fanouts),
        }

    def to_json_text(self) -> str:
        """Stable, diffable serialization: sorted keys, indented, trailing newline."""
        return json.dumps(self.to_json_dict(), sort_keys=True, indent=2) + "\n"


@dataclass(frozen=True)
class ReconcileFinding:
    """One reported change between an existing artifact and the fresh derivation.

    ``kind`` is one of:

    - ``"added"``: a path the current pipeline reaches that the old artifact
      did not record.
    - ``"removed"``: a path the old artifact recorded whose forced node and
      value still exist, but nothing currently reaches it.
    - ``"stale-override"``: a path the old artifact recorded whose forced
      node or value no longer exists in the pipeline at all -- reported
      distinctly per AC-017 rather than silently folded into "removed".
    """

    kind: str
    path_id: str
    detail: str = ""

    def to_dict(self) -> dict:
        return {"kind": self.kind, "path_id": self.path_id, "detail": self.detail}


@dataclass(frozen=True)
class ReconcileResult:
    artifact: CoverageArtifact
    findings: tuple[ReconcileFinding, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict:
        return {
            "artifact": self.artifact.to_json_dict(),
            "findings": [f.to_dict() for f in self.findings],
        }


def artifact_path_for(pipeline_path: Path) -> Path:
    """Return the coverage artifact's path, beside the pipeline it covers.

    `.json`, not `.yaml`/`.yml` -- see the module docstring: a `*.yaml`
    sidecar in a pack's `pipelines/` directory is deployed and registered as
    if it were its own pipeline.
    """
    return pipeline_path.parent / f"{pipeline_path.stem}.stub-coverage.json"


def generate(
    workspace_root: Path, pipeline_path: Path, binding_profile: str | None = None
) -> CoverageArtifact:
    """Derive a fresh :class:`CoverageArtifact` from the pipeline alone.

    Static only -- calls `stub_paths.enumerate_paths`, which performs full
    startup validation but never executes a single node.
    """
    result = enumerate_paths(workspace_root, pipeline_path, binding_profile=binding_profile)
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    paths = {
        p.path_id: CoveragePath(p.forced_node_id, p.forced_value, p.expected_terminals)
        for p in result.paths
    }
    return CoverageArtifact(
        pipeline_id=config.id,
        paths=paths,
        fanout_overrides=dict(result.fanout_overrides),
        non_derivable_fanouts=result.non_derivable_fanouts,
    )


def _load_existing_paths(artifact_file: Path) -> dict[str, dict]:
    if not artifact_file.is_file():
        return {}
    try:
        raw = json.loads(artifact_file.read_text(encoding="utf-8")) or {}
    except json.JSONDecodeError:
        return {}
    paths = raw.get("paths") if isinstance(raw, dict) else None
    return paths if isinstance(paths, dict) else {}


def reconcile(
    workspace_root: Path,
    pipeline_path: Path,
    binding_profile: str | None = None,
    existing: Path | None = None,
) -> ReconcileResult:
    """Diff the on-disk artifact (if any) against a fresh derivation.

    Returns the fresh :class:`CoverageArtifact` (the caller writes this --
    see `write_artifact`) plus the findings the diff is worth reporting:
    added paths, removed-but-still-valid paths, and stale overrides whose
    node/value no longer exists in the current pipeline at all.

    ``existing`` names the artifact to diff AGAINST, defaulting to the one
    beside ``pipeline_path``. It exists so a caller writing to a relocated
    artifact can reconcile against that same file rather than against a
    stale copy at the default location.
    """
    fresh = generate(workspace_root, pipeline_path, binding_profile=binding_profile)
    artifact_file = existing if existing is not None else artifact_path_for(pipeline_path)
    old_paths = _load_existing_paths(artifact_file)
    if not old_paths:
        findings = tuple(ReconcileFinding("added", path_id) for path_id in sorted(fresh.paths))
        return ReconcileResult(fresh, findings)

    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    node_ids = {n.id for n in config.nodes}
    values_by_node = decision_values(config)

    findings: list[ReconcileFinding] = []
    for path_id in sorted(old_paths):
        if path_id in fresh.paths:
            continue
        entry = old_paths[path_id] if isinstance(old_paths[path_id], dict) else {}
        forced_node = entry.get("forced_node") or ""
        forced_value = entry.get("forced_value") or ""
        if not forced_node:
            findings.append(ReconcileFinding("removed", path_id))
            continue
        if forced_node not in node_ids:
            findings.append(
                ReconcileFinding(
                    "stale-override",
                    path_id,
                    f"node '{forced_node}' no longer exists in the pipeline",
                )
            )
            continue
        if forced_value not in values_by_node.get(forced_node, []):
            findings.append(
                ReconcileFinding(
                    "stale-override",
                    path_id,
                    f"'{forced_value}' is not a currently declared branch/channel "
                    f"of node '{forced_node}'",
                )
            )
            continue
        findings.append(ReconcileFinding("removed", path_id))

    for path_id in sorted(fresh.paths):
        if path_id not in old_paths:
            findings.append(ReconcileFinding("added", path_id))

    return ReconcileResult(fresh, tuple(findings))


def write_artifact(
    pipeline_path: Path, artifact: CoverageArtifact, output: Path | None = None
) -> Path:
    """Write ``artifact`` to ``output``, or beside the pipeline by default.

    Always overwrites with the fresh derived content -- see the module
    docstring for why reconcile is diff-and-report rather than merge.
    """
    target = output if output is not None else artifact_path_for(pipeline_path)
    target.write_text(artifact.to_json_text(), encoding="utf-8")
    return target


def generate_and_write(
    workspace_root: Path,
    pipeline_path: Path,
    binding_profile: str | None = None,
    output: Path | None = None,
) -> ReconcileResult:
    """Reconcile against any existing artifact, then write the fresh content.

    The single entry point the CLI's ``stub-coverage-generate`` subcommand
    and any future caller should use: it reports the diff AND leaves the
    artifact file holding exactly the fresh derivation.

    ``output`` redirects the write target (e.g. a repository test tree the
    artifact has been relocated to), and the diff reconciles against that
    same file. Reconciling against the default location while writing
    elsewhere made the two diverge permanently: once ``--output`` was used,
    the artifact beside the pipeline never moved again, so every subsequent
    run re-reported the identical diff and the drift guard could never reach
    a clean state.
    """
    result = reconcile(
        workspace_root,
        pipeline_path,
        binding_profile=binding_profile,
        existing=output,
    )
    write_artifact(pipeline_path, result.artifact, output=output)
    return result
