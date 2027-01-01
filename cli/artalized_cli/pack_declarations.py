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

"""What the installed packs' pipelines need from the environment the server runs in.

A node declares ``capabilities.executables`` and ``capabilities.credentials``, and an ``agent``
node on a real (non-mock) binding runs the Claude Code CLI. ``artalized doctor`` reads those
declarations from the packs installed in a workspace and checks each against the registered
service's environment (REQ-PLATFORM-078). The scan reads the pipeline YAML directly and validates
nothing: an invalid pipeline is reported by the checks that own validation.
"""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

from artalized_pipeline.assistant_backends.claude_code import ClaudeCodeBackend
from artalized_pipeline.pack_resolution import authored_pack_source, fetched_pack_source

_MOCK_BINDING_PROFILE = "mock"
_AGENT_NODE_TYPE = "agent"


@dataclass(frozen=True, order=True)
class DeclarationLocation:
    """The pipeline that declares a need, and the directory name of the pack that ships it."""

    pack: str
    pipeline: str

    def __str__(self) -> str:
        return f"{self.pack}/{self.pipeline}"


@dataclass
class PackDeclarations:
    """Executable and credential names mapped to the locations that need them."""

    executables: dict[str, set[DeclarationLocation]] = field(default_factory=dict)
    credentials: dict[str, set[DeclarationLocation]] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return bool(self.executables or self.credentials)


def _declared_names(capabilities: object, key: str) -> list[str]:
    if not isinstance(capabilities, dict):
        return []
    names = capabilities.get(key)
    if not isinstance(names, list):
        return []
    return [name for name in names if isinstance(name, str) and name]


def _read_pipeline(path: Path) -> dict | None:
    try:
        document = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError):
        return None
    pipeline = document.get("pipeline") if isinstance(document, dict) else None
    return pipeline if isinstance(pipeline, dict) else None


def _record_pipeline(
    declarations: PackDeclarations, pipeline: dict, location: DeclarationLocation
) -> None:
    uses_real_agent_tool = pipeline.get("binding_profile") != _MOCK_BINDING_PROFILE
    nodes = pipeline.get("nodes")
    for node in nodes.values() if isinstance(nodes, dict) else []:
        if not isinstance(node, dict):
            continue
        capabilities = node.get("capabilities")
        for name in _declared_names(capabilities, "executables"):
            declarations.executables.setdefault(name, set()).add(location)
        for name in _declared_names(capabilities, "credentials"):
            declarations.credentials.setdefault(name, set()).add(location)
        if node.get("type") == _AGENT_NODE_TYPE and uses_real_agent_tool:
            declarations.executables.setdefault(ClaudeCodeBackend.executable, set()).add(location)


def read_pack_declarations(workspace_root: Path) -> PackDeclarations:
    """The executables and credentials the packs installed in ``workspace_root`` declare."""
    declarations = PackDeclarations()
    for source in (authored_pack_source(workspace_root), fetched_pack_source(workspace_root)):
        if not source.is_dir():
            continue
        for pack_dir in sorted(path for path in source.iterdir() if path.is_dir()):
            pipeline_files = sorted(
                [*(pack_dir / "pipelines").glob("*.yaml"), *(pack_dir / "pipelines").glob("*.yml")]
            )
            for pipeline_file in pipeline_files:
                pipeline = _read_pipeline(pipeline_file)
                if pipeline is not None:
                    _record_pipeline(
                        declarations,
                        pipeline,
                        DeclarationLocation(pack=pack_dir.name, pipeline=pipeline_file.stem),
                    )
    return declarations
