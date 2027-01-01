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

"""Settings only the engine provides, under the reserved ``engine.`` prefix (REQ-PIPELINE-144).

A pipeline's config settings (REQ-PIPELINE-055) take their value from a ``<stem>.config.json``
default, a workspace file a pack names (REQ-PIPELINE-141) or a per-run override. Some facts of a
run are none of those: the engine decides them. ``engine.assistant`` is the first, the name of the
assistant backend (``ai_tool``) the binding the pipeline resolved names (``claude``, or the mock,
noop or scripted backend of a binding profile; empty for a pipeline that resolves none).

An engine-provided setting is read exactly like a declared one, with no declaration of its own:

* a ``when:`` gate names it as ``config.engine.assistant`` (a dotted setting id);
* a prompt region condition names it as ``engine.assistant`` (upstream's bare dotted key);
* a text site names it as ``${config.engine.assistant}`` or ``${engine.assistant}``.

It is read-only. No pipeline or pack declares an id in the ``engine.`` namespace, no workspace
file supplies one and a per-run override of one is refused, so a gate can never follow a claim
about the backend instead of the binding the run executes on. It is derived once per pipeline,
after the pipeline's binding resolves, so a nested pipeline reports its own binding's backend,
and it is recorded with the run's other resolved settings under the origin ``engine``.

A literal compared with ``engine.assistant`` must be the name of a registered assistant backend
or the empty string, so a gate for a backend the platform cannot run is refused at startup and
never silently false.
"""

from collections.abc import Callable, Iterable, Mapping

from .config_sources import ENGINE_SETTING_PREFIX, ORIGIN_ENGINE, ResolvedSetting
from .models import ConfigSettingDeclaration, ConfigValueType, PipelineConfig

ASSISTANT_SETTING_ID = f"{ENGINE_SETTING_PREFIX}assistant"

#: Every engine-provided setting id, each read by :data:`_VALUE_READERS`.
ENGINE_SETTING_IDS: tuple[str, ...] = (ASSISTANT_SETTING_ID,)

_VALUE_READERS: dict[str, Callable[[PipelineConfig], str]] = {
    ASSISTANT_SETTING_ID: lambda config: config.ai_tool or "",
}


def is_engine_setting_id(setting_id: str) -> bool:
    """Whether *setting_id* is in the reserved ``engine.`` namespace, known or not."""
    return setting_id.startswith(ENGINE_SETTING_PREFIX)


def engine_setting_values(config: PipelineConfig) -> dict[str, str]:
    """The text of every engine-provided setting for *config*, read from what it resolved.

    ``engine.assistant`` is ``config.ai_tool``: empty until the pipeline's binding has resolved
    (a gate evaluated earlier reads no backend) and for a pipeline that needs none.
    """
    return {setting_id: reader(config) for setting_id, reader in _VALUE_READERS.items()}


def engine_resolved_settings(config: PipelineConfig) -> dict[str, ResolvedSetting]:
    """The engine-provided settings as a run records them: value and origin ``engine``.

    A setting with no value (a pipeline that resolved no backend) is not recorded, so a pipeline
    that uses nothing of the engine records nothing, as a pipeline with no settings always did.
    """
    return {
        setting_id: ResolvedSetting(value, ORIGIN_ENGINE)
        for setting_id, value in engine_setting_values(config).items()
        if value
    }


def engine_declarations(config: PipelineConfig) -> dict[str, ConfigSettingDeclaration]:
    """The engine-provided settings as declarations, so validators that read declared settings accept them."""
    return {
        setting_id: ConfigSettingDeclaration(value=value, type=ConfigValueType.STRING)
        for setting_id, value in engine_setting_values(config).items()
    }


def settings_in_scope(config: PipelineConfig) -> dict[str, ConfigSettingDeclaration]:
    """The pipeline's declared settings and the engine-provided ones: every id a reference may name."""
    return {**config.declared_config, **engine_declarations(config)}


def engine_allowed_values(setting_id: str, backend_names: Iterable[str]) -> tuple[str, ...] | None:
    """The values a literal compared with *setting_id* may take, ``None`` for an id with no closed set.

    *backend_names* are the assistant backends the platform can run (the caller reads the
    registry at validation time, so a backend registered later is accepted without a change
    here; this module cannot import the registry, which imports it back). The empty string is
    also allowed: it is what a pipeline with no backend reads.
    """
    allowed: tuple[str, ...] | None = None
    if setting_id == ASSISTANT_SETTING_ID:
        allowed = (*sorted(backend_names), "")
    return allowed


def reserved_prefix_problems(setting_ids: Mapping[str, object] | list[str]) -> list[str]:
    """One problem per id in *setting_ids* that sits in the reserved ``engine.`` namespace."""
    return [
        f"setting '{setting_id}' is in the '{ENGINE_SETTING_PREFIX}' namespace, which is reserved "
        f"for settings the engine provides ({', '.join(ENGINE_SETTING_IDS)}); a pipeline cannot "
        f"declare one"
        for setting_id in setting_ids
        if is_engine_setting_id(setting_id)
    ]
