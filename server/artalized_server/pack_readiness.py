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

"""Per-pipeline readiness of a pack in a workspace (REQ-PLATFORM-075 AC 3).

Adding a pack answers, for every pipeline it ships, whether a run of it would
start or be refused at startup validation, and when refused, why and how to fix
it. The answer comes from the engine's own validator -- the one a real run
calls -- so a pipeline reported ready here cannot be refused for a startup
reason once triggered, and the reason and remedy text matches what the run
monitor shows for the same refusal.
"""

from dataclasses import dataclass, field
from pathlib import Path

from artalized_pipeline.engine import (
    GENERIC_STARTUP_REMEDY,
    PipelineStartupError,
    issues_of,
    validate_pipeline_startup,
)
from artalized_pipeline.pack_resolution import PackResolutionError

from .pack_pipelines import list_pack_pipeline_configs
from .pack_resolution import pipeline_yaml_path
from .runner import _sanitize_failure_message


@dataclass(frozen=True)
class PipelineReadiness:
    """Whether one pack pipeline would start, with each refusal's reason and remedy."""

    pack: str
    pipeline: str
    ready: bool
    issues: tuple[dict[str, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict:
        return {
            "pack": self.pack,
            "pipeline": self.pipeline,
            "ready": self.ready,
            "issues": [dict(issue) for issue in self.issues],
        }


def _issue_dict(reason: str, remedy: str) -> dict[str, str]:
    return {
        "reason": _sanitize_failure_message(reason),
        "remedy": _sanitize_failure_message(remedy),
    }


def _readiness_of(workspace_root: Path, pack: str, pipeline_config: str) -> PipelineReadiness:
    pipeline = Path(pipeline_config).stem
    yaml_path = pipeline_yaml_path(workspace_root, pipeline_config)
    issues: tuple[dict[str, str], ...] = ()
    try:
        validate_pipeline_startup(workspace_root, yaml_path)
    except PipelineStartupError as exc:
        issues = tuple(_issue_dict(issue.reason, issue.remedy) for issue in issues_of(exc))
    except PackResolutionError as exc:
        issues = (_issue_dict(str(exc), GENERIC_STARTUP_REMEDY),)
    except Exception as exc:  # noqa: BLE001 - a broken pipeline file must not break the install reply
        # A file the loader cannot parse raises its own error type rather than a
        # startup refusal; it is still a pipeline that would not start.
        issues = (
            _issue_dict(
                f"pipeline file cannot be read or parsed: {exc}",
                GENERIC_STARTUP_REMEDY,
            ),
        )
    return PipelineReadiness(pack=pack, pipeline=pipeline, ready=not issues, issues=issues)


def pipeline_readiness(workspace_root: Path, pack: str) -> list[PipelineReadiness]:
    """Validate every pipeline *pack* ships in *workspace_root* the way a run would.

    Blocking and file-system bound: callers on the event loop run it in a
    worker thread. Returns an empty list for a pack that ships no pipelines.
    """
    return [
        _readiness_of(workspace_root, pack, pipeline_config)
        for pipeline_config in list_pack_pipeline_configs(workspace_root, pack)
    ]
