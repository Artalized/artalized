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

import shutil
import stat
from pathlib import Path

from artalized_pipeline.config_root import config_root
from artalized_pipeline.deploy import ARTALIZED_VERSION

_TEMPLATES_DIR = Path(__file__).parent / "templates" / "artalized"

# Directories created as part of the workspace skeleton.
_SKELETON_DIRS = [
    "schemas",
    "scripts",
]

# Generated files: source template path → destination relative to .artalized/.
# These are always overwritten on every deploy.
_GENERATED_FILES = [
    (_TEMPLATES_DIR / "schemas" / "pipeline.schema.json", "schemas/pipeline.schema.json"),
    (_TEMPLATES_DIR / "scripts" / "check-version.sh", "scripts/check-version.sh"),
]


def deploy_workspace(
    workspace_root: Path,
    artalized_version: str = ARTALIZED_VERSION,
) -> None:
    """Initialize or update the .artalized/ folder skeleton in a target workspace.

    Creates the workspace-level structure Artalized needs to operate. The command is
    idempotent: re-running it updates generated files (schema, scripts, VERSION) without
    touching project-specific content such as workflow contracts and pipeline configs
    managed by the pack deploy mechanism.

    Generated files (always overwritten):
      .artalized/schemas/pipeline.schema.json
      .artalized/scripts/check-version.sh
      .artalized/VERSION

    Project-owned files (never touched by this function):
      .artalized/nodes/       — populated by the pack deploy (REQ-PLATFORM-002)
      .artalized/pipelines/   — populated by the pack deploy (REQ-PLATFORM-002)
      .artalized/extended/    — target-authored overlay; committed to the target
                                repository and never written or deleted by any
                                deploy operation (REQ-PLATFORM-007)
      .artalized/overlays/    — project overlays of pack pipelines' agent-context
                                fields; committed to the target repository and
                                never written or deleted by any deploy operation
                                (REQ-PIPELINE-120)
      .artalized/agent-context.yaml — the workspace's default agent-context
                                sources for its isolated pipelines; committed
                                to the target repository and never written or
                                deleted by any deploy operation
                                (REQ-PIPELINE-124)

    Args:
        workspace_root: Root of the target workspace (receives .artalized/).
        artalized_version: Artalized version string written to the VERSION file.
    """
    artalized_dir = config_root(workspace_root)

    for subdir in _SKELETON_DIRS:
        (artalized_dir / subdir).mkdir(parents=True, exist_ok=True)

    for src, dest_rel in _GENERATED_FILES:
        dest = artalized_dir / dest_rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)

    _make_scripts_executable(artalized_dir / "scripts")

    version_file = artalized_dir / "VERSION"
    version_file.write_text(f"{artalized_version}\n")


def _make_scripts_executable(scripts_dir: Path) -> None:
    """Set executable bit on all .sh files in scripts_dir."""
    if not scripts_dir.exists():
        return
    for script in scripts_dir.glob("*.sh"):
        current = script.stat().st_mode
        script.chmod(current | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
