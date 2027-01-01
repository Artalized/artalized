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

"""Discovery of the pipelines a pack ships.

A pack does not declare its pipelines: its `pipelines/` directory is the whole
index. For a fetched third-party pack that directory is
`.artalized/packs-fetched/<pack>/pipelines/`, written and purged wholesale by
the pack installer; for an authored pack it is `.artalized/packs/<pack>/pipelines/`
(or wherever the workspace's authored source is configured to); for a
first-party pack it is the platform's own `packs/<pack>/pipelines/`, which is
never copied into the workspace at all.

Either way the pipeline is *addressed* by a pack address (pack name and file,
not a path), so the config-path prefix stays the pack's provenance marker --
what scopes reconciliation to a single pack without a redundant registry
column that could disagree with the filesystem, and what keeps a registration
row identical whichever kind of pack backs it and whichever layer resolves it.
"""

from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.config_sources import (
    ConfigSourcesError,
    declared_settings,
    load_config_sources,
    registration_problems,
)
from artalized_pipeline.generated_packs import GenerationError

from .pack_resolution import pipeline_yaml_path, resolve_pack_directory, resolve_pack_root

# The installer copies both spellings out of a pack's source `pipelines/`
# directory, so both count as shipped pipelines.
_PIPELINE_SUFFIXES = (".yaml", ".yml")


# The `pipeline` of the error recorded when a generated pack could not be produced at all, so
# no single pipeline of it can be named.
GENERATION_ERROR_PIPELINE = "(generation)"

# The `pipeline` of the error recorded when a pack's `config_sources` declaration is rejected: it
# belongs to the pack, not to one pipeline (REQ-PIPELINE-141).
CONFIG_SOURCES_ERROR_PIPELINE = "(config_sources)"


@dataclass(frozen=True)
class PackPipelineError:
    """One pack pipeline that could not be registered, and why.

    Carries the pack and the pipeline alongside the reason so the report can
    name all three without the caller re-deriving them from a path.
    """

    pack: str
    pipeline: str
    reason: str

    def to_dict(self) -> dict[str, str]:
        return {"pack": self.pack, "pipeline": self.pipeline, "reason": self.reason}


def pack_pipeline_config_prefix(pack_name: str) -> str:
    """Pack-address prefix every pipeline config of *pack_name* starts with."""
    return f"{pack_name}:pipelines/"


def list_pack_pipeline_configs(workspace_root: Path, pack_name: str) -> list[str]:
    """Pack-address config values of the pipelines *pack_name* currently ships.

    Reads whichever layer resolves *pack_name*'s `pipelines/` directory --
    authored, then fetched, then the platform source for a first-party pack --
    so the result reflects what that layer actually holds. A pack the platform
    ships is not installed at all, so its pipelines are read from the platform
    pack source -- and are therefore always the running platform's, with no
    reinstall standing between an edit and the next registration.

    The returned addresses are the same either way: a pack pipeline's config
    value does not depend on which layer answers for it.

    Returns an empty list for a pack that ships no pipelines at all, and for a generated
    pack whose generator fails (see :func:`list_pack_pipeline_configs_with_error`).
    """
    return list_pack_pipeline_configs_with_error(workspace_root, pack_name)[0]


def list_pack_pipeline_configs_with_error(
    workspace_root: Path, pack_name: str
) -> tuple[list[str], str | None]:
    """The pipelines *pack_name* ships, and the generator's reason when it could not be produced.

    Listing a generated pack's pipelines generates its current key when absent (REQ-PLATFORM-077),
    so the pipelines exist before any run. A generator that fails yields no pipelines and its
    reason, naming the extension, instead of an exception: the caller records it against the
    pack and carries on with every other pack. The reason is `None` for every other pack.
    """
    try:
        pipelines_dir = resolve_pack_directory(workspace_root, pack_name, "pipelines")
    except GenerationError as error:
        return [], str(error)
    if pipelines_dir is None:
        return [], None
    prefix = pack_pipeline_config_prefix(pack_name)
    configs = [
        f"{prefix}{entry.name}"
        for entry in sorted(pipelines_dir.iterdir())
        if entry.is_file() and entry.suffix in _PIPELINE_SUFFIXES
    ]
    return configs, None


def pack_config_sources_problem(
    workspace_root: Path, pack_name: str, shipped_configs: list[str]
) -> str | None:
    """Why the pack's `config_sources` declaration is rejected at registration, or None (REQ-PIPELINE-141).

    A malformed entry, a path that is absolute or leaves the workspace, a setting id that no
    pipeline of the pack declares in its `<stem>.config.json` and a declared default that is not
    among the setting's `values` are each named by setting id (or by the path), so the pack author
    fixes the declaration rather than meeting a refused run.
    """
    try:
        sources = load_config_sources(resolve_pack_root(workspace_root, pack_name), pack_name)
    except ConfigSourcesError as exc:
        return f"invalid config_sources in pack '{pack_name}': {exc}"
    problems: list[str] = []
    if sources is not None:
        yaml_paths = [pipeline_yaml_path(workspace_root, config) for config in shipped_configs]
        problems = registration_problems(sources, declared_settings(yaml_paths))
    return "; ".join(problems) or None


def count_shipped_pipelines(workspace_root: Path, pack_name: str) -> int:
    """Number of pipelines *pack_name* currently ships (its `pipelines_shipped`).

    A thin wrapper over `list_pack_pipeline_configs` so callers that only need
    the count -- the pack surface's registration-state reporting -- do not
    have to know how a pack's pipelines are addressed.
    """
    return len(list_pack_pipeline_configs(workspace_root, pack_name))
