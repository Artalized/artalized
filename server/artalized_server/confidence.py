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

"""Target-pipeline confidence-threshold resolution (REQ-PLATFORM-030).

The Autonomous Pipeline Monitor's supervised/autonomous mode gate reuses the
target pipeline's existing `confidence_threshold` YAML field
(`pipeline.confidence_threshold`, parsed into
`pipeline/artalized_pipeline/models.py::PipelineConfig.confidence_threshold`
as a `str | None`). That field predates this requirement (REQ-PIPELINE-001)
and was never consumed by the engine's own routing after HITL evolved past it
(see REQ-PIPELINE-001's Notes) — this is a new use of an existing,
unconsumed-until-now field, not a claim that the engine already acts on it.

Because the field's pre-existing type is `str | None` with no enforced
numeric format, this module is deliberately tolerant: any value that parses
as a float is accepted; anything else (missing field, non-numeric string) is
treated as "no threshold configured". A `None` result must never be treated
by a caller as "always autonomous" — the safe default the caller applies is
supervised, per the platform's Human-in-the-Loop-by-Design principle: never
silently autonomous on unset or ambiguous configuration.
"""

from pathlib import Path

import yaml

from .config_root import is_within_workspace_or_config_root, resolve_logical_config_path
from .registry import PipelineNotFoundError, PipelineRegistry
from .store import SQLiteStateStore


def resolve_target_confidence_threshold(db_path: Path, pipeline_id: str) -> float | None:
    """Return the target pipeline's `confidence_threshold` as a float, or `None`.

    Reads the pipeline's currently-registered YAML file fresh (not a cached
    snapshot) — mirrors `api.py::_resolve_live_node_config_for_pipeline`'s
    "authoritative config" approach for the same reason: the monitor's mode
    decision should reflect the pipeline definition as it stands right now,
    not a stale registration-time snapshot.

    Returns `None` when the pipeline record, its YAML file, the
    `confidence_threshold` field, or its parse as a float is unavailable —
    every failure mode collapses to the same "no threshold configured"
    result, since none of them changes what the caller should safely do.
    """
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        registry = PipelineRegistry(store)
        try:
            record = registry.get(pipeline_id)
        except PipelineNotFoundError:
            return None
    finally:
        store.close()

    workspace_root = Path(record.workspace_path).resolve()
    yaml_path = resolve_logical_config_path(workspace_root, record.pipeline_config).resolve()
    if not is_within_workspace_or_config_root(yaml_path, workspace_root):
        # The pipeline's own config path escapes its workspace root -- refuse
        # to read it rather than following a path outside the sandboxed
        # workspace tree.
        return None

    try:
        content = yaml_path.read_text(encoding="utf-8")
    except OSError:
        return None
    try:
        raw = yaml.safe_load(content)
    except yaml.YAMLError:
        return None

    threshold = ((raw or {}).get("pipeline") or {}).get("confidence_threshold")
    if threshold is None:
        return None
    try:
        return float(threshold)
    except (TypeError, ValueError):
        return None
