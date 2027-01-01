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

"""The project-visible copy of what a pack's ``resolve`` command printed (REQ-PIPELINE-147).

A ``resolve`` command runs in a sandbox that cannot reach the project's configuration root, so the
engine writes the values it snapshotted to ``<config root>/resolved-config.json`` for inspection:
``{"<pack>": {"resolved_at": <iso>, "run_id": <id>, "values": {...}}}``, one entry per pack,
the entry of a pack replaced and every other pack's kept. The file is replaced atomically and is
readable by its owner only. It is a convenience copy: a write failure warns and never fails a run.
"""

import json
import logging
import os
import tempfile
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path

from .config_root import config_root

logger = logging.getLogger(__name__)

RESOLVED_CONFIG_FILENAME = "resolved-config.json"


def _held_document(path: Path) -> dict:
    """The packs already recorded in *path*; an absent or unreadable file holds none."""
    held: dict = {}
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        document = None
    if isinstance(document, dict):
        held = document
    return held


def write_resolved_config(
    workspace_root: Path, run_id: str, resolved_values: Mapping[str, Mapping[str, object]]
) -> None:
    """Record each pack's resolved *resolved_values* in the config root's ``resolved-config.json``."""
    if not resolved_values:
        return
    path = config_root(workspace_root) / RESOLVED_CONFIG_FILENAME
    resolved_at = datetime.now(timezone.utc).isoformat()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        document = _held_document(path)
        for pack, values in resolved_values.items():
            document[pack] = {"resolved_at": resolved_at, "run_id": run_id, "values": dict(values)}
        descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".resolved-config-")
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(document, handle, indent=2, sort_keys=True)
            os.chmod(temporary, 0o600)
            os.replace(temporary, path)
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
    except OSError as exc:
        logger.warning("could not write %s: %s", path, exc)
