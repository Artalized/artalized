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
"""Import boundary of the reference generator: it may import only the authoring module."""

import ast
from pathlib import Path

from artalized_pipeline import authoring

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
GENERATOR_DIRECTORY = REPOSITORY_ROOT / "packs" / "reference" / "generator"
PLATFORM_PACKAGES = ("artalized_pipeline", "artalized_server")
ALLOWED_MODULE = "artalized_pipeline.authoring"


def _generator_sources() -> list[Path]:
    return sorted(GENERATOR_DIRECTORY.glob("*.py"))


def _platform_imports(source: Path) -> list[tuple[str, tuple[str, ...]]]:
    """Return (module, imported names) for every import of a platform package in *source*."""
    found: list[tuple[str, tuple[str, ...]]] = []
    for node in ast.walk(ast.parse(source.read_text())):
        if isinstance(node, ast.Import):
            found.extend((alias.name, ()) for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            found.append((node.module or "", tuple(alias.name for alias in node.names)))
    return [(module, names) for module, names in found if module.split(".")[0] in PLATFORM_PACKAGES]


def test_reference_generator_exists():
    assert _generator_sources(), "packs/reference/generator holds no generator module"


def test_generator_imports_the_platform_only_through_the_authoring_module():
    offenders = [
        f"{source.name}: {module}"
        for source in _generator_sources()
        for module, _ in _platform_imports(source)
        if module != ALLOWED_MODULE
    ]

    assert offenders == []


def test_generator_uses_at_least_one_authoring_name():
    imported = [
        module for source in _generator_sources() for module, _ in _platform_imports(source)
    ]

    assert ALLOWED_MODULE in imported


def test_every_name_the_generator_imports_is_public_in_the_authoring_module():
    missing = [
        f"{source.name}: {name}"
        for source in _generator_sources()
        for module, names in _platform_imports(source)
        if module == ALLOWED_MODULE
        for name in names
        if name not in authoring.__all__
    ]

    assert missing == []


def test_boundary_check_flags_an_import_of_another_platform_module(tmp_path):
    offending = tmp_path / "offending.py"
    offending.write_text("from artalized_pipeline.engine import validate_pipeline_startup\n")

    assert [module for module, _ in _platform_imports(offending)] == ["artalized_pipeline.engine"]
