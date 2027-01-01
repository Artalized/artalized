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

"""The package declares every third-party module it imports as a runtime dependency.

An installed `artalized-pipeline` (the engine tool environment) carries only what its
`[project].dependencies` name, and the platform runs a generating extension's command under
that same interpreter. A module imported at runtime but declared only in the dev group is
present in the development venv and absent from an installed engine, where the import fails
at the first use (the acme pack generator's `import jsonschema` did).
"""

import ast
import re
import sys
import tomllib
from importlib.metadata import packages_distributions
from pathlib import Path

PIPELINE_ROOT = Path(__file__).resolve().parent.parent
PACKAGE_ROOT = PIPELINE_ROOT / "artalized_pipeline"
OWN_PACKAGE_PREFIX = "artalized_"


def _normalized(distribution_name: str) -> str:
    return re.sub(r"[-_.]+", "-", distribution_name).lower()


def _declared_runtime_distributions() -> set[str]:
    project = tomllib.loads((PIPELINE_ROOT / "pyproject.toml").read_text())["project"]
    return {
        _normalized(re.split(r"[<>=!~\[;\s]", requirement, maxsplit=1)[0])
        for requirement in project["dependencies"]
    }


def _imported_third_party_modules() -> dict[str, str]:
    """Map each non-stdlib, non-artalized top-level module imported by the package to one importer."""
    modules: dict[str, str] = {}
    for source in sorted(PACKAGE_ROOT.rglob("*.py")):
        for node in ast.walk(ast.parse(source.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            else:
                names = []
            for name in names:
                top_level = name.split(".")[0]
                if top_level not in sys.stdlib_module_names and not top_level.startswith(
                    OWN_PACKAGE_PREFIX
                ):
                    modules.setdefault(top_level, str(source.relative_to(PIPELINE_ROOT)))
    return modules


def test_every_third_party_import_is_a_declared_runtime_dependency():
    declared = _declared_runtime_distributions()
    providers = packages_distributions()
    undeclared = {
        module: importer
        for module, importer in _imported_third_party_modules().items()
        if not declared & {_normalized(name) for name in providers.get(module, [module])}
    }
    assert not undeclared, (
        "imported at runtime but absent from [project].dependencies in pipeline/pyproject.toml "
        f"(module: first importer): {undeclared}"
    )
