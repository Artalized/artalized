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

"""Platform features a pack can declare it needs, and the refusal when one is missing.

The feature list lives once, in the pipeline schema (`x-artalized-features`), so it
changes with the schema capability it names and never depends on a version string.
A pack or a pack generator declares `requires: [<feature>, ...]`; install, generation
and `artalized doctor` all check it through :func:`unsupported_features_message`.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

PIPELINE_SCHEMA_PATH = (
    Path(__file__).parent / "templates" / "artalized" / "schemas" / "pipeline.schema.json"
)
FEATURE_LIST_KEY = "x-artalized-features"
FEATURE_ANNOTATION_KEY = "x-artalized-feature"
REQUIRES_FIELD = "requires"


def platform_features() -> list[str]:
    """Return the platform features this engine supports, read from the pipeline schema."""
    schema = json.loads(PIPELINE_SCHEMA_PATH.read_text(encoding="utf-8"))
    return list(schema[FEATURE_LIST_KEY])


def missing_features(requires: Iterable[str]) -> list[str]:
    """Return the declared features the platform lacks, in declaration order, without repeats.

    A name the platform has never listed counts as missing: a newer pack can name a
    feature added after this platform was built.
    """
    supported = set(platform_features())
    return list(dict.fromkeys(name for name in requires if name not in supported))


def unsupported_features_message(owner: str, missing: Iterable[str]) -> str:
    """The one refusal message, naming every missing feature and how to upgrade."""
    names = ", ".join(missing)
    return (
        f"{owner} requires platform features this platform lacks: {names}. "
        "Reinstall the platform tools from a newer checkout and restart the server."
    )


def declared_requires(block: Any) -> list[str]:
    """Return the `requires` list of a manifest or generator block; empty when absent or malformed."""
    raw = block.get(REQUIRES_FIELD) if isinstance(block, dict) else None
    return [name for name in raw if isinstance(name, str)] if isinstance(raw, list) else []


def manifest_requires(manifest: dict) -> list[str]:
    """Every feature a pack manifest declares, at its top level and in its `generator` block."""
    generator = manifest.get("generator") if isinstance(manifest, dict) else None
    return list(dict.fromkeys([*declared_requires(manifest), *declared_requires(generator)]))


def requires_refusal(manifest: dict, owner: str) -> str | None:
    """The refusal message for a manifest, or None when the platform supports all it needs."""
    missing = missing_features(manifest_requires(manifest))
    return unsupported_features_message(owner, missing) if missing else None
