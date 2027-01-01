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

"""The project-overlay markers the monitor and the editor read (REQ-UI-119).

A project overlay (REQ-PIPELINE-120) changes a node's effective ``mcp_servers``,
``instruction_files``, ``context_sources`` or ``tools`` in memory, so a client reading the
pack's own YAML cannot tell why the node behaves as it does. Both surfaces therefore get one
read-only description of the change, per node::

    {"file": ".artalized/overlays/<pack>/<pipeline>.yaml",
     "changes": [{"field", "entry", "scope", "base", "effective"}, ...]}

The monitor shows the overlay the run applied (read back from the run row, frozen when the run
started); the editor shows the overlay on disk now, which is what the next run applies. Neither
writes anything, and the editor's own save path never sees this data.
"""

import logging
from pathlib import Path
from typing import Any

from artalized_pipeline.engine import PipelineStartupError, load_pipeline_config
from artalized_pipeline.models import AppliedOverlay
from artalized_pipeline.pack_resolution import pack_of_pipeline_path, split_pack_address
from artalized_pipeline.pipeline_overlay import (
    PipelineOverlayError,
    apply_overlay_text,
    overlay_file_path,
    read_overlay_text,
)

logger = logging.getLogger(__name__)


def node_overlays_from_record(record: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Group one recorded overlay's field changes by node id into the per-node wire shape.

    A record written before the field changes were recorded has none, so it marks nothing.
    """
    by_node: dict[str, dict[str, Any]] = {}
    for change in record.get("field_changes") or []:
        node = by_node.setdefault(change["node_id"], {"file": record["file"], "changes": []})
        node["changes"].append({key: value for key, value in change.items() if key != "node_id"})
    return by_node


def run_node_overlays(
    applied_overlays: list[dict[str, Any]], pipeline_config: str
) -> dict[str, dict[str, Any]]:
    """The per-node markers of the run's own pipeline, from the overlays the run recorded.

    ``pipeline_config`` is the registration's address (``<pack>:pipelines/<name>.yaml``); a
    run tree shares one record list, so the entry of the run's own pipeline is picked by the
    pack and pipeline name it recorded. A pipeline outside every pack takes no overlay.
    """
    split = split_pack_address(pipeline_config)
    if split is None:
        return {}
    pack, relative_parts = split
    pipeline_name = Path(relative_parts[-1]).stem
    for record in applied_overlays:
        if record.get("pack") == pack and record.get("pipeline") == pipeline_name:
            return node_overlays_from_record(record)
    return {}


def editor_node_overlays(workspace_root: Path, pipeline_path: Path) -> dict[str, dict[str, Any]]:
    """The per-node markers of the overlay on disk now for the pipeline at ``pipeline_path``.

    Empty when the pipeline belongs to no pack, the pack has no overlay for it, or the engine
    would refuse the overlay (the refusal reaches the editor through the review findings, never
    through this payload). Reading never alters the pack file or the overlay file.
    """
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    if pack is None:
        return {}
    overlay_path = overlay_file_path(workspace_root, pack, pipeline_path.stem)
    text = read_overlay_text(overlay_path)
    if text is None:
        return {}
    try:
        config = load_pipeline_config(pipeline_path, workspace_root, defer_overlay=True)
        applied: AppliedOverlay = apply_overlay_text(config, workspace_root, overlay_path, text)
    except (PipelineOverlayError, PipelineStartupError, OSError, ValueError) as exc:
        logger.debug("No overlay markers for %s: %s", pipeline_path, exc)
        return {}
    return node_overlays_from_record(applied.to_record())
