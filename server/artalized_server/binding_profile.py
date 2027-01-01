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

"""The binding profile a server-started run resolves (REQ-BUG-030).

A run has one binding profile, decided where its row is created: the explicit option, else the
top-level pipeline's declared profile, else `default`. The engine applies the same three steps
for a caller that passes none, so the two sides cannot disagree.
"""

from pathlib import Path

from artalized_pipeline.pipeline_header import pipeline_section

DEFAULT_BINDING_PROFILE = "default"


def read_declared_binding_profile(yaml_path: Path) -> str:
    """Return the pipeline's declared `binding_profile` from the YAML file.

    REQ-UI-064 AC-001: the launcher preselects this profile in its
    binding-profile selector. Defaults to `"default"` when the file is
    missing, unreadable, fails to parse, omits the field, or carries a
    non-string value -- mirroring the engine's own `binding_profile_raw =
    cfg.get("binding_profile", "default")` default (engine.py). The lazy
    reader mirrors `read_user_invocable`: schema validation is the
    engine's responsibility at config load time; this helper is purely the
    API-surface accessor.
    """
    section = pipeline_section(yaml_path)
    if section is None:
        return DEFAULT_BINDING_PROFILE
    value = section.get("binding_profile", DEFAULT_BINDING_PROFILE)
    if not isinstance(value, str) or not value.strip():
        return DEFAULT_BINDING_PROFILE
    return value.strip()


def resolve_binding_profile(explicit: str | None, yaml_path: Path) -> str:
    """The run's profile: the explicit option, else the declared one, else `default`."""
    if explicit:
        return explicit
    return read_declared_binding_profile(yaml_path)
